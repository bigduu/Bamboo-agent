//! Time and publication rules are Host decisions. Count a send reservation
//! even if the connection is interrupted or the process dies before reply.
use super::*;
use model::{Action, Decision};

const DAILY_HOST: usize = 96;
const DAILY_PROJECT: usize = 24;
const WINDOW: Duration = Duration::hours(24);

pub(super) struct Update {
    pub decision: Decision,
    pub marker: String,
    pub attention: Option<String>,
    pub pending: bool,
}

pub(super) enum Outcome {
    Updated(Box<Update>),
    Deferred(Reason),
    Held(Reason),
    Expired,
}

impl Outcome {
    pub(super) fn updated(update: Update) -> Self {
        Self::Updated(Box::new(update))
    }
}

impl Portfolio {
    pub(super) fn next_permit(
        &self,
        id: &ProjectId,
        now: DateTime<Utc>,
    ) -> Option<(DateTime<Utc>, Reason)> {
        let mut all = Vec::new();
        let mut local = Vec::new();
        for (project, at) in &self.attempts {
            if *at > now - WINDOW {
                all.push(*at);
                if project == id {
                    local.push(*at);
                }
            }
        }
        if let Some(at) = budget_end(&mut all, DAILY_HOST)
            .into_iter()
            .chain(budget_end(&mut local, DAILY_PROJECT))
            .max()
        {
            return Some((at, Reason::Budget));
        }
        local
            .iter()
            .max()
            .map(|t| *t + MIN_INTERVAL)
            .filter(|t| *t > now)
            .map(|at| (at, Reason::Cooldown))
    }

    pub(super) fn reserve(&mut self, id: &ProjectId, now: DateTime<Utc>) -> bool {
        self.attempts.retain(|(_, at)| *at > now - WINDOW);
        let gate = self.next_permit(id, now);
        let Some(entry) = self.projects.get_mut(id) else {
            return false;
        };
        let goal = &mut entry.goal;
        if let Some((at, reason)) = gate {
            goal.schedule(at, Some(reason));
            return false;
        }
        self.attempts.push((id.clone(), now));
        goal.last_check_at = Some(now);
        goal.last_check_result = Some(CheckResult::Checking);
        goal.schedule(now + MIN_INTERVAL, Some(Reason::Cooldown));
        true
    }

    pub(super) fn finish(&mut self, id: &ProjectId, outcome: Outcome, now: DateTime<Utc>) {
        let Some(entry) = self.projects.get_mut(id) else {
            return;
        };
        let mut blocked = None;
        let mut manager_blocked = false;
        let mut repeated_attention = false;
        if matches!(entry.goal.last_check_result, Some(CheckResult::Checking)) {
            entry.goal.last_check_result = Some(match &outcome {
                Outcome::Updated(update) if update.decision.action != Action::Blocked => {
                    CheckResult::Checked
                }
                Outcome::Deferred(_) => CheckResult::Deferred,
                Outcome::Expired => CheckResult::Interrupted,
                _ => CheckResult::Blocked,
            });
        }
        if let Outcome::Updated(ref update) = outcome {
            let action = update.decision.action;
            manager_blocked = action == Action::Blocked;
            repeated_attention =
                update.attention.is_some() && entry.last_attention == update.attention;
            if action == Action::Advance && update.attention.is_some() {
                let text = entry.attention_text();
                blocked = Some((text, entry.last_attention != update.attention));
            }
            entry.last_attention.clone_from(&update.attention);
        }
        let result = match outcome {
            Outcome::Expired => {
                entry.goal.hold(Status::Expired, None);
                Some((
                    Kind::Stopped,
                    entry.say(
                        "授权已到期，请决定是否续期。",
                        "Authorization expired. Renew to continue.",
                    ),
                ))
            }
            Outcome::Held(reason) => Some(entry.problem(reason, Status::Blocked)),
            Outcome::Deferred(reason) => {
                if matches!(reason, Reason::Model | Reason::Source | Reason::Capacity) {
                    entry.failures = entry.failures.saturating_add(1);
                }
                if entry.failures >= 3 {
                    Some(entry.problem(reason, Status::Failed))
                } else {
                    let minutes = if reason == Reason::Busy {
                        1
                    } else if entry.failures >= 2 {
                        30
                    } else {
                        5
                    };
                    entry.goal.next_reason = None;
                    entry
                        .goal
                        .schedule(now + Duration::minutes(minutes), Some(reason));
                    None
                }
            }
            Outcome::Updated(update) => entry.publish(*update, now),
        };
        if entry.goal.status != Status::Active {
            entry.revoke();
            entry.resume_until = None;
        }
        if let Some((text, changed)) = blocked {
            entry.goal.blocker = Some(text.clone());
            if changed {
                self.report(id, Kind::Blocked, Author::Host, text, now);
            }
        }
        if let Some((kind, text)) = result {
            if kind == Kind::Blocked && repeated_attention {
                return;
            }
            let origin = if manager_blocked || matches!(kind, Kind::Review | Kind::Progress) {
                Author::Manager
            } else {
                Author::Host
            };
            self.report(id, kind, origin, text, now);
        }
    }
}

fn budget_end(attempts: &mut [DateTime<Utc>], max: usize) -> Option<DateTime<Utc>> {
    let index = attempts.len().checked_sub(max)?;
    attempts.sort_unstable();
    Some(attempts[index] + WINDOW)
}

impl Entry {
    pub(super) fn say(&self, zh: &str, en: &str) -> String {
        if self.goal.language.to_ascii_lowercase().starts_with("zh") {
            zh
        } else {
            en
        }
        .into()
    }

    fn attention_text(&self) -> String {
        self.say(
            "有工单或执行者需要你处理，请查看待办。",
            "A Ticket or Worker needs your attention. Check pending decisions.",
        )
    }

    fn problem(&mut self, reason: Reason, status: Status) -> (Kind, String) {
        let text = match reason {
            Reason::Owner => self.say("项目经理有待你回复的问题或审批，请打开对话处理。","Open the Project Manager conversation for a pending question or approval."),
            Reason::Permission => self.say("授权或工单范围不匹配，请核对后再继续。","Check Project access and the authorized Ticket scope before continuing."),
            Reason::Capacity => self.say("暂时没有可用的工作目录或执行名额，请检查派单条件。","Check the available worktrees and dispatch capacity."),
            Reason::Model => self.say("连续检查失败，请核对模型配置后恢复。","Repeated checks failed. Verify the configured model before resuming."),
            _ => self.say("项目证据不足或需要你处理，请核对工单与验收条件。","Review the Tickets and acceptance criteria. Evidence is missing or an owner decision is required."),
        };
        self.goal.blocker = Some(text.clone());
        self.goal
            .hold(status, (reason != Reason::Owner).then_some(reason));
        (Kind::Blocked, text)
    }

    fn publish(&mut self, update: Update, now: DateTime<Utc>) -> Option<(Kind, String)> {
        let Update {
            decision: d,
            marker,
            attention,
            pending,
        } = update;
        if self.marker.as_ref() != Some(&marker) {
            self.unchanged_since = now;
        }
        self.marker = Some(marker);
        self.failures = 0;
        let stalled = pending && now - self.unchanged_since >= Duration::hours(2);
        self.goal.steps = d.steps;
        self.goal.progress = Some(d.progress.clone());
        self.goal.blocker = d.blocker;
        self.goal.next_reason = Some(d.next_reason);
        self.goal
            .schedule(now + Duration::minutes(i64::from(d.next_minutes)), None);
        match d.action {
            Action::Plan => {
                let text = self.say(
                    "请审核项目经理拟定的工单和依赖关系，确认后才会创建工单。",
                    "Review the proposed Tickets and dependencies before creating them.",
                );
                self.goal.proposed_plan = d.proposed_plan.unwrap_or_default();
                self.goal.hold(Status::Active, Some(Reason::Owner));
                self.goal.blocker = Some(text.clone());
                Some((Kind::Blocked, text))
            }
            Action::Blocked => {
                // A pending Ticket decision or dependency may be resolved
                // outside this dialog. Preserve only the existing grant and
                // stop timed inference until the evidence actually changes.
                if attention.is_some() || pending {
                    self.goal.hold(Status::Active, Some(Reason::Changes));
                } else {
                    self.goal.hold(Status::Blocked, None);
                }
                Some((
                    Kind::Blocked,
                    self.goal.blocker.clone().unwrap_or(d.progress),
                ))
            }
            Action::Review | Action::Complete => {
                self.goal.hold(Status::Review, None);
                Some((Kind::Review, d.progress))
            }
            Action::Advance => {
                let work = d.work_id.unwrap_or_default();
                let lead = self.say("已派发工单", "Dispatched Ticket");
                Some((Kind::Dispatched, format!("{lead} {work}")))
            }
            _ if stalled || attention.is_some() => {
                let text = if stalled {
                    self.say(
                        "任务持续两小时没有进展，请核对依赖和执行状态。",
                        "No progress for two hours. Check dependencies and Worker status.",
                    )
                } else {
                    self.attention_text()
                };
                self.goal.hold(Status::Active, Some(Reason::Changes));
                self.goal.blocker = Some(text.clone());
                Some((Kind::Blocked, text))
            }
            Action::Progress => Some((Kind::Progress, d.progress)),
            Action::Wait => None,
        }
    }
}
