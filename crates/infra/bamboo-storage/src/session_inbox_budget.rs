use crate::FileSessionInbox;
use bamboo_domain::json_size;
use bamboo_domain::{
    SessionInboxLimits, SessionInboxPort, SessionMessageEnvelope, SessionMessageKind,
};

/// Byte accounting for fresh Child outcomes admitted at one Inbox boundary.
pub struct ChildOutcomeBudget {
    limit_bytes: usize,
    admitted_bytes: usize,
}

impl ChildOutcomeBudget {
    pub fn from_inbox(inbox: &dyn SessionInboxPort) -> Self {
        let limits = inbox
            .as_any()
            .and_then(|port| port.downcast_ref::<FileSessionInbox>())
            .map_or_else(SessionInboxLimits::default, FileSessionInbox::limits);
        Self {
            limit_bytes: limits.max_payload_bytes,
            admitted_bytes: 0,
        }
    }

    /// Upper bound for one freshly published outcome, including its wrapper.
    pub fn max_payload_bytes(&self) -> usize {
        self.limit_bytes
    }

    /// Returns the admission cost, or `None` when the outcome must wait for
    /// the next batch. Replay and unrelated inputs have zero cost.
    pub fn admission_bytes(
        &self,
        envelope: &SessionMessageEnvelope,
        already_admitted: bool,
    ) -> serde_json::Result<Option<usize>> {
        if already_admitted || envelope.kind != SessionMessageKind::ChildOutcome {
            return Ok(Some(0));
        }
        // Count the same serialized envelope that the Inbox limits on write.
        let bytes = json_size::measure(envelope)?;
        // The first outcome can advance even if it was saved under a larger
        // limit. Subsequent fresh outcomes then wait behind this boundary.
        if self.admitted_bytes == 0 || self.admitted_bytes.saturating_add(bytes) <= self.limit_bytes
        {
            return Ok(Some(bytes));
        }
        tracing::debug!(
            session_id = %envelope.target_session_id,
            admitted_bytes = self.admitted_bytes,
            next_outcome_bytes = bytes,
            limit_bytes = self.limit_bytes,
            "Child outcome exceeds the remaining Inbox batch budget"
        );
        Ok(None)
    }

    pub fn record_committed(&mut self, bytes: usize) {
        self.admitted_bytes = self.admitted_bytes.saturating_add(bytes);
    }
}
