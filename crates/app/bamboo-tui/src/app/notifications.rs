//! Transient status and the bounded notification history have different lifetimes.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeLevel {
    Info,
    Warn,
    Error,
}

/// One entry in the notification scrollback (viewed with `Ctrl+L`). Errors and
/// warnings would otherwise be lost when the next status message overwrites the
/// single status line.
#[derive(Debug, Clone)]
pub struct Notification {
    pub level: NoticeLevel,
    pub text: String,
    pub at: DateTime<Utc>,
    /// Background session that produced the notice. `Enter` in the log jumps
    /// to the most recent linked session.
    pub session_id: Option<String>,
    /// Structured activity category. Ordinary notices retain `Notice`, while
    /// run lifecycle entries let the Activity overlay group and label durable
    /// execution state without parsing display text.
    pub kind: ActivityKind,
    /// Server run identity when the event contract exposes one. Entries that
    /// arrive before `ExecutionStarted` remain grouped under the session.
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    Notice,
    Run,
    Tool,
    Input,
    Permission,
    Connection,
    Compression,
    Plan,
    Budget,
    SubAgent,
}

impl ActivityKind {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Notice => "notice",
            Self::Run => "run",
            Self::Tool => "tool",
            Self::Input => "input",
            Self::Permission => "permission",
            Self::Connection => "connection",
            Self::Compression => "compression",
            Self::Plan => "plan",
            Self::Budget => "budget",
            Self::SubAgent => "sub-agent",
        }
    }
}

impl App {
    /// Record a notification in the scrollback log and mirror it to the
    /// transient status line. Warn/error entries bump the unseen-alert badge
    /// until the log is opened. The log is capped so it can't grow unbounded.
    pub(super) fn notify_background_session(
        &mut self,
        session_key: impl Into<String>,
        level: NoticeLevel,
        text: impl Into<String>,
    ) {
        // An explicit session does not have to replace the active routing context.
        let session = session_key.into();
        let label = short_session_id(&session);
        let text = format!("[{label}] {}", text.into());
        self.append_notification(ActivityKind::Notice, level, text, Some(session), None);
    }

    pub(super) fn notify(&mut self, level: NoticeLevel, text: impl Into<String>) {
        if let Some(session) = self.routing_background_session.clone() {
            self.notify_background_session(session, level, text);
            return;
        }
        let text = text.into();
        self.status_message.clone_from(&text);
        self.append_notification(ActivityKind::Notice, level, text, None, None);
    }

    pub(super) fn record_activity(
        &mut self,
        kind: ActivityKind,
        level: NoticeLevel,
        text: impl Into<String>,
    ) {
        let text = text.into();
        let session_id = self
            .routing_background_session
            .clone()
            .or_else(|| self.chat.session_id.clone())
            .or_else(|| Some(format!("@local:{}", self.chat.context_id)));
        let run_id = self.chat.run_status.run_id.clone();
        if self.notifications.last().is_some_and(|entry| {
            entry.kind == kind
                && entry.session_id == session_id
                && entry.run_id == run_id
                && entry.text == text
        }) {
            return;
        }
        self.append_notification(kind, level, text, session_id, run_id);
    }

    fn append_notification(
        &mut self,
        kind: ActivityKind,
        level: NoticeLevel,
        text: String,
        session_id: Option<String>,
        run_id: Option<String>,
    ) {
        if matches!(level, NoticeLevel::Warn | NoticeLevel::Error) {
            self.unseen_alerts = self.unseen_alerts.saturating_add(1);
        }
        self.notifications.push(Notification {
            level,
            text,
            at: Utc::now(),
            session_id,
            kind,
            run_id,
        });
        const CAP: usize = 200;
        if self.notifications.len() > CAP {
            let excess = self.notifications.len() - CAP;
            self.notifications.drain(0..excess);
        }
    }

    pub(super) fn refresh_transient_status(&mut self, now: Instant) -> bool {
        const STATUS_TTL: Duration = Duration::from_secs(5);
        if self.status_message != self.status_message_observed {
            self.status_message_observed
                .clone_from(&self.status_message);
            self.status_message_expires_at =
                (!self.status_message.is_empty()).then_some(now + STATUS_TTL);
            return true;
        }
        if self
            .status_message_expires_at
            .is_some_and(|deadline| deadline <= now)
        {
            self.status_message.clear();
            self.status_message_observed.clear();
            self.status_message_expires_at = None;
            return true;
        }
        false
    }
}
