//! A read-only live projection for State First. No arbitrary tool text, user
//! data, paths, or model-generated forecasts may cross this boundary.
use super::ExecCommandScope;
use serde_json::{json, Value};

#[derive(Default, serde::Serialize)]
pub(super) struct Metrics {
    pub(super) presentations: usize,
    bytes: usize,
    peak_bytes: usize,
}

impl ExecCommandScope {
    /// Bounded summary of receipts belonging to this invocation, including
    /// evidence that became invalid as the candidate inventory changed.
    pub fn verification_context(&self, session: &str) -> Option<String> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        // A final tool-free review may inspect existing evidence. It cannot
        // record more checks or re-enable any shell operations.
        if !state.recording(session) {
            return None;
        }
        let running = state.command_running();
        let recovery = state.recovery.as_ref()?;
        let (frame, mut view) = match recovery.verification_view() {
            Some((frame, view)) => (Some(frame), view),
            None => (None, json!({"complete":false,"gap":"unavailable"})),
        };
        state.verification.project(frame.as_ref(), &mut view);
        state.behavior.project(frame.as_ref(), &mut view);
        state.delivery(frame.as_ref(), running).project(&mut view);
        if !recovery.criteria.is_empty() {
            view["criteria"] = recovery.criteria.project();
            if view["epoch"] == 0 || view["delivery"]["review_pending"].is_number() {
                view["verify"] = json!(recovery.criteria.guidance());
            }
        }
        if view["criteria"].is_null()
            && view["epoch"] == 0
            && view["delivery"].is_null()
            && view["complete"] == true
            && view["checks"].is_null()
            && view["behavior"].is_null()
            && view["deferred"].is_null()
            && view["current"].is_null()
        {
            return None;
        }
        drop(state);
        Some(bounded(view))
    }

    /// Called only after an actual chat stream carrying this Host segment was
    /// established. No counter changes during planning or retries before send.
    pub fn record_verification_context(&self, session: &str, bytes: usize) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recording(session) && bytes > 0 {
            let metrics = &mut state.state_context;
            metrics.presentations = metrics.presentations.saturating_add(1);
            metrics.bytes = metrics.bytes.saturating_add(bytes);
            metrics.peak_bytes = metrics.peak_bytes.max(bytes);
        }
    }
}

// Preserve at least the highest priority entry from each section and the
// totals. Never truncate serialized JSON, even when all limits are reached.
fn bounded(mut view: Value) -> String {
    const LIMIT: usize = 1160;
    for keep in (1..=3).rev() {
        for key in ["current", "checks", "behavior"] {
            if let Some(items) = view.get_mut(key).and_then(Value::as_array_mut) {
                items.truncate(keep);
            }
        }
        let text = view.to_string();
        if text.len() <= LIMIT {
            return text;
        }
    }
    // Prefer compact receipts over dropping the entire live plan.
    for key in ["current", "behavior", "checks"] {
        if let Some(row) = view
            .pointer_mut(&format!("/{key}/0"))
            .and_then(Value::as_object_mut)
        {
            row.retain(|k, _| {
                matches!(
                    k.as_str(),
                    "command_id"
                        | "candidate_id"
                        | "binding"
                        | "outcome"
                        | "status"
                        | "change"
                        | "recheck"
                        | "review_pending"
                )
            });
        }
    }
    let text = view.to_string();
    if text.len() <= LIMIT {
        return text;
    }
    let mut fallback = json!({"complete":false,"gap":"verification_context_limit"});
    if let Some(delivery) = view.get("delivery") {
        fallback["delivery"] = delivery.clone();
    }
    if let Some(criteria) = view.get("criteria") {
        fallback["criteria"] = criteria.clone();
    }
    fallback.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shrinking_a_view_keeps_complete_json_and_counts() {
        let rows = vec![json!({"candidate_id":1, "observed":"x".repeat(223)}); 3];
        let text = bounded(json!({"current":rows,"checks":rows,"behavior":rows,"checks_total":10}));
        assert!(text.len() <= 1240);
        let view: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(view["checks_total"], 10);
        for key in ["current", "checks", "behavior"] {
            assert_eq!(view[key].as_array().unwrap().len(), 1);
        }
    }
}
