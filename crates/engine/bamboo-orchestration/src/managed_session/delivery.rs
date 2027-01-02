//! Correlate ordinary session Inbox receipts with their exact visible copies.
use super::completed_delivery_update;
use bamboo_domain::{
    is_matching_session_message, session::history::is_hidden_from_ui, Message,
    ObserverSupervisedRootInput, Role, Session, SessionMessageEnvelope,
};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use std::collections::HashMap;

pub const DELIVERY_SOURCES: &str = "worker_delivery_sources_v1";
pub const DELIVERY_CHECKS: &str = "worker_delivery_checks_v1";
pub const PATHS_VERIFIED: &str = "The reported paths were verified in the claimed Git revision.";
pub const PATHS_MISSING: &str = "Some reported paths are absent from the claimed Git revision.";
pub const GIT_UNAVAILABLE: &str = "Git verification was unavailable for this delivery.";

pub const DELIVERY_DRAFT: &str = "worker_delivery_draft_v1";

struct ReportSource {
    text: String,
    current: bool,
    key: Option<bamboo_domain::SessionMessageId>,
}

// Only call for exact transcript envelopes. The receipt binds the Supervisor
// lifetime and this particular input. Compare the remaining outcome (including
// the Worker birth, terminal sequence and final message) and its rendered text.
fn delivery_key(
    session: &Session,
    row: &Message,
    report: &str,
) -> Option<bamboo_domain::SessionMessageId> {
    use bamboo_domain::{SessionMessageId, SupervisorReference};
    let supervisor = SupervisorReference {
        session_id: session.id.clone(),
        incarnation_id: session.supervisor_incarnation_id()?,
    };
    let marker = row.metadata_value("session_message")?;
    let mut outcome = marker["body"]["data"].clone();
    let [input] = outcome["inputs"].as_array()?.as_slice() else {
        return None;
    };
    let input: ObserverSupervisedRootInput = serde_json::from_value(input.clone()).ok()?;
    let _: DateTime<Utc> = serde_json::from_value(outcome["target_created_at"].clone()).ok()?;
    if input.generation == 0
        || marker["correlation_id"] != input.operation_id.as_str()
        || outcome["sequence"].as_u64()? == 0
        || outcome["run_id"].as_str()?.is_empty()
        || outcome["target_session_id"].as_str()?.is_empty()
    {
        return None;
    }
    let final_message = outcome.as_object_mut()?.remove("final_message");
    if SessionMessageId::supervised_root_outcome(&supervisor, session.created_at, &outcome).as_str()
        != row.id
    {
        return None;
    }
    outcome.as_object_mut()?.remove("inputs");
    Some(SessionMessageId::stable(
        "worker-display",
        &json!([outcome, final_message, report]),
    ))
}

#[derive(Clone)]
pub struct PublishedDelivery {
    pub verification: Option<String>,
}

#[derive(Default)]
pub struct PublishedDeliveries {
    published: HashMap<String, PublishedDelivery>,
}

impl PublishedDeliveries {
    pub fn published_delivery(&self, source_id: &str) -> Option<PublishedDelivery> {
        self.published.get(source_id).cloned()
    }

    pub fn read(session: &Session) -> Self {
        let mut copies_by_source = Self::default();
        let mut reports = HashMap::new();
        let mut acknowledged = HashMap::new();
        for (i, row) in session.messages.iter().enumerate() {
            if row.role == Role::User {
                let Some(marker) = row.metadata_value("session_message") else {
                    continue;
                };
                let Ok(envelope) = serde_json::from_value::<SessionMessageEnvelope>(marker.clone())
                else {
                    continue;
                };
                if envelope.target_session_id != session.id
                    || !is_matching_session_message(row, &envelope)
                    || envelope.is_human_interactive_input()
                {
                    continue;
                }
                let current = session
                    .session_inbox_admission()
                    .is_some_and(|s| s.contains(&envelope.id));
                if let Some(update) = completed_delivery_update(row, &session.id) {
                    let key = delivery_key(session, row, &update.report);
                    if current || key.is_some() {
                        reports.insert(
                            row.id.as_str(),
                            ReportSource {
                                key,
                                text: update.report,
                                current,
                            },
                        );
                    }
                }
                continue;
            }
            if row.role != Role::Assistant || row.tool_calls.as_ref().is_some_and(|c| !c.is_empty())
            {
                continue;
            }
            if let Some(sources) = row
                .metadata
                .as_ref()
                .and_then(|m| m[DELIVERY_SOURCES].as_array())
            {
                // Rebuild receipt acknowledgements from the exact visible copy.
                // A verification adds evidence. Keep that whole copy in context.
                let checks = row.metadata.as_ref().and_then(|m| m.get(DELIVERY_CHECKS));
                if checks.is_some_and(|v| v.as_array().is_none_or(|a| a.len() != sources.len())) {
                    continue;
                }

                let originals: Option<Vec<_>> = sources
                    .iter()
                    .enumerate()
                    .map(|(index, id)| {
                        let source = reports.get(id.as_str()?)?;

                        let text = &source.text;
                        let suffix = checks.map(|a| &a[index]).filter(|v| !v.is_null());
                        match suffix {
                            None => Some(text.clone()),
                            Some(value) => match value.as_str()? {
                                check @ (PATHS_VERIFIED | PATHS_MISSING | GIT_UNAVAILABLE) => {
                                    Some(format!("{text}\n\n{check}"))
                                }
                                _ => None,
                            },
                        }
                    })
                    .collect();
                if !is_hidden_from_ui(row)
                    && originals
                        .is_some_and(|parts| !parts.is_empty() && parts.join("\n\n") == row.content)
                {
                    for (slot, id) in sources.iter().filter_map(Value::as_str).enumerate() {
                        let check = checks.and_then(|values| values[slot].as_str());
                        acknowledged.insert(id, (i, check));
                    }
                }
            }
        }
        if !acknowledged.is_empty() && session.supervisor_incarnation_id().is_some() {
            let mut copies = HashMap::new();
            for (id, source) in &reports {
                if let (Some(key), Some(&copy)) = (&source.key, acknowledged.get(id)) {
                    let latest = copies.entry(key).or_insert(copy);
                    if copy.0 > latest.0 {
                        *latest = copy;
                    }
                }
            }
            for (id, source) in &reports {
                if !source.current {
                    continue;
                }
                if let Some(&copy) = source.key.as_ref().and_then(|k| copies.get(k)) {
                    copies_by_source.published.insert(
                        (*id).to_owned(),
                        PublishedDelivery {
                            verification: copy.1.map(str::to_owned),
                        },
                    );
                }
            }
        }
        copies_by_source
    }
}
