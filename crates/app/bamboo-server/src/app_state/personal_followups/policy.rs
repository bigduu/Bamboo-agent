//! Pure scheduling, budget and report rules. Wall-clock decisions also run
//! when a laptop wakes from sleep. Only the next live slot can be consumed.
use super::book::{Book, Reason, Report, ReportKind, Status, Watch};
use super::model::{Action, Decision};
use super::timing::Brief;
use chrono::{DateTime, Duration, Utc};
use std::collections::HashSet;
use uuid::Uuid;

const DAILY_CALLS: usize = 48;
const EVENT_COOLDOWN: Duration = Duration::minutes(1);
const BRIEF_GRACE: Duration = Duration::minutes(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Due {
    Brief(Brief),
    Watch(Uuid),
}

impl Due {
    pub fn id(self) -> Option<Uuid> {
        match self {
            Self::Brief(_) => None,
            Self::Watch(id) => Some(id),
        }
    }

    pub fn brief(self) -> Option<ReportKind> {
        match self {
            Self::Brief(b) => Some(b.kind),
            Self::Watch(_) => None,
        }
    }
}

impl Book {
    pub fn due(&self, now: DateTime<Utc>, dirty: &HashSet<Uuid>) -> Option<Due> {
        if self.paused {
            return None;
        }
        if let Some(brief) = self
            .next_brief
            .filter(|b| b.at <= now && self.brief_retry_at.is_none_or(|retry| retry <= now))
        {
            return Some(Due::Brief(brief));
        }
        self.watches
            .iter()
            .filter(|w| w.status == Status::Active && w.expires_at.is_some_and(|end| end > now))
            .filter(|w| {
                w.next_check_at.is_some_and(|at| at <= now)
                    || (dirty.contains(&w.id)
                        && w.last_check_at.is_none_or(|at| at + EVENT_COOLDOWN <= now)
                        && w.reason.is_none())
            })
            .min_by_key(|w| w.last_check_at)
            .map(|w| Due::Watch(w.id))
    }

    pub fn skip_missed_brief(&mut self, now: DateTime<Utc>) -> bool {
        if self.next_brief.is_some_and(|b| b.at + BRIEF_GRACE < now) {
            self.advance_brief(now);
            return true;
        }
        false
    }

    pub fn advance_brief(&mut self, now: DateTime<Utc>) {
        self.brief_retry_at = None;
        self.next_brief = self.settings.as_ref().and_then(|s| s.next_brief(now));
    }

    pub fn watch(&self, due: Due) -> Option<&Watch> {
        self.watches.iter().find(|w| Some(w.id) == due.id())
    }

    pub fn still_current(&self, due: Due, now: DateTime<Utc>) -> bool {
        !self.paused
            && match due {
                Due::Brief(b) => self.next_brief == Some(b) && b.at + BRIEF_GRACE >= now,
                Due::Watch(_) => self.watch(due).is_some_and(|w| {
                    w.status == Status::Active && w.expires_at.is_some_and(|end| end > now)
                }),
            }
    }

    /// Reserve two of the rolling day's calls for daily briefings. A failed,
    /// cancelled or interrupted request costs the same as a completed one.
    pub fn budget_until(&mut self, due: Due, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.attempts.retain(|at| *at + Duration::days(1) > now);
        self.attempts.sort_unstable();
        let limit = if due.id().is_some() {
            DAILY_CALLS - 2
        } else {
            DAILY_CALLS
        };
        if self.attempts.len() >= limit {
            return Some(self.attempts[self.attempts.len() - limit] + Duration::days(1));
        }
        if let Some(watch) = self.watch(due) {
            if let Some(at) = watch
                .last_check_at
                .max(watch.last_attempt_at)
                .filter(|at| *at + EVENT_COOLDOWN > now)
            {
                return Some(at + EVENT_COOLDOWN);
            }
        }
        None
    }

    /// The reservation and its retry floor become durable together. If a
    /// control edit interrupts a slow briefing it must yield to other work.
    pub fn reserve(&mut self, due: Due, now: DateTime<Utc>) -> Result<(), super::Error> {
        match due {
            Due::Brief(_) => self.brief_retry_at = Some(now + EVENT_COOLDOWN),
            Due::Watch(id) => self.watch_mut(id)?.last_attempt_at = Some(now),
        }
        self.attempts.push(now);
        Ok(())
    }

    pub fn report(&mut self, due: Due, kind: ReportKind, text: String, now: DateTime<Utc>) {
        self.reports.insert(
            0,
            Report {
                id: Uuid::new_v4(),
                watch_id: due.id(),
                kind,
                text,
                created_at: now,
                read: false,
            },
        );
        self.trim();
    }

    pub fn failed(&mut self, due: Due, reason: Reason, now: DateTime<Utc>) {
        match due {
            Due::Brief(_) => {
                self.advance_brief(now);
                let language = self
                    .settings
                    .as_ref()
                    .map(|s| s.language.as_str())
                    .unwrap_or("auto");
                let message = match language.split('-').next().unwrap_or("") {
                    "zh" if language == "zh-TW" || language.starts_with("zh-Hant") =>
                        "這次未能產生簡報。請檢查個人待辦事項與模型是否可用。",
                    "zh" => "本次简报未生成。请检查个人待办和模型是否可用。",
                    "hi" => "सारांश तैयार नहीं हो सका। अपने व्यक्तिगत काम और मॉडल की उपलब्धता जाँचें।",
                    "ja" => "今回のまとめを作成できませんでした。個人のタスクとモデルを確認してください。",
                    "ko" => "브리핑을 만들 수 없습니다. 개인 할 일과 모델을 확인하세요.",
                    "fr" => "Le bilan a échoué. Vérifiez vos tâches personnelles et le modèle.",
                    "de" => "Der Bericht ist fehlgeschlagen. Prüfe deine Aufgaben und das Modell.",
                    "es" => "No se pudo crear el resumen. Revisa tus tareas personales y el modelo.",
                    _ => "Could not prepare this briefing. Check your personal agenda and model.",
                };
                self.report(due, ReportKind::Blocked, message.to_string(), now);
            }
            Due::Watch(id) => {
                if let Ok(w) = self.watch_mut(id) {
                    w.last_check_at = Some(now);
                    w.failures = w.failures.saturating_add(1);
                    if w.failures >= 3 {
                        w.stop(Status::Failed);
                    } else {
                        w.next_check_at = Some(now + Duration::minutes(i64::from(w.failures) * 5));
                    }
                    w.reason = Some(reason);
                }
            }
        }
    }

    pub fn accept(&mut self, due: Due, hash: String, decision: Decision, now: DateTime<Utc>) {
        if let Due::Brief(brief) = due {
            self.advance_brief(now);
            self.report(due, brief.kind, decision.text, now);
            return;
        }
        let Some(id) = due.id() else { return };
        let prior = self.reports.iter().find(|r| r.watch_id == Some(id));
        let duplicate = prior.is_some_and(|r| r.text == decision.text);
        // The same evidence can become a blocker as a deadline approaches.
        // Allow the first escalation, never a succession of reworded alerts.
        let escalating = decision.action == Action::Blocked
            && prior.is_some_and(|r| r.kind == ReportKind::Update);
        // Many small changes to the same source are one interruption.
        // New blockers and terminal results still surface immediately.
        let recent = prior.is_some_and(|r| r.created_at + Duration::minutes(15) > now);
        let Ok(w) = self.watch_mut(id) else { return };
        w.last_observation = Some(hash.clone());
        w.last_check_at = Some(now);
        w.failures = 0;
        w.reason = None;
        w.next_check_at = Some(now + Duration::minutes(i64::from(decision.next_minutes)));
        let kind = match decision.action {
            Action::Wait => return,
            Action::Complete => {
                w.stop(Status::Completed);
                ReportKind::Completed
            }
            _ if duplicate
                || (!escalating && (recent || w.last_notified.as_ref() == Some(&hash))) =>
            {
                return
            }
            Action::Update => ReportKind::Update,
            Action::Blocked => ReportKind::Blocked,
        };
        w.last_notified = Some(hash);
        self.report(due, kind, decision.text, now);
    }
}
