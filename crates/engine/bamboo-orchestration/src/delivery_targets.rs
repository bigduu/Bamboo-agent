//! Each task can own multiple exact PR commitments. A new observation
//! replaces only the evidence at the same task, repository, PR and base.
use crate::{conditions::validate, status::Binding};
use bamboo_domain::{
    ConditionKind, ConditionWait, Observation, Session, SessionMessageId, WaitReceipt,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};

pub const KEY: &str = "runtime.delivery_targets_v2";
const LIMIT: usize = 16;
const VALID_FOR: chrono::Duration = chrono::Duration::minutes(15);
#[derive(Clone, Serialize, Deserialize)]
pub struct Target {
    owner: String,
    pub receipt: WaitReceipt,
}

fn task_owner(session: &Session, plan: &ConditionWait) -> Option<String> {
    let id = plan.delivery_task.as_ref()?;
    let list = session
        .task_list
        .as_ref()
        .filter(|t| t.session_id == session.id)?;
    let mut matching = list.items.iter().filter(|t| t.id == *id);
    let task = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    Some(
        SessionMessageId::stable(
            "delivery-owner-v2",
            &json!([
                session.id,
                session.created_at,
                session.conversation_reset,
                list.created_at,
                task.id,
                task.description,
                task.completion_criteria
            ]),
        )
        .to_string(),
    )
}

fn key(w: &ConditionWait) -> Option<(&str, String, &str, &str)> {
    let pr = w
        .conditions
        .iter()
        .find(|c| c.kind.forge() && c.kind != ConditionKind::IssueClosed)?;
    Some((
        w.delivery_task.as_deref()?,
        w.repository.as_ref()?.to_ascii_lowercase(),
        pr.target.as_str(),
        w.base.as_deref()?,
    ))
}

pub fn validate_scope(w: &ConditionWait) -> bool {
    if w.delivery_task.is_none() {
        return w.checkout.is_none();
    }
    w.delivery
        && key(w).is_some()
        && w.delivery_task.as_ref().is_some_and(|id| {
            !id.is_empty()
                && id.trim() == id
                && id.len() <= 128
                && !id.chars().any(char::is_control)
        })
        && w.checkout.as_deref().is_none_or(|path| {
            path.len() <= 256
                && path.split('/').all(|p| {
                    !p.is_empty()
                        && p != "."
                        && p != ".."
                        && p.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
                })
        })
}

/// Never accept an absolute path or an escaping symlink from tool input.
/// The Host must still check the resolved Git origin and revision.
pub fn checkout(root: &Path, plan: &ConditionWait) -> Option<PathBuf> {
    if !root.is_absolute() || !validate_scope(plan) {
        return None;
    }
    let Some(relative) = plan.checkout.as_ref() else {
        return Some(root.to_path_buf());
    };
    let root = root.canonicalize().ok()?;
    let dir = root.join(relative).canonicalize().ok()?;
    (dir.starts_with(&root) && dir != root && dir.join(".git").exists()).then_some(dir)
}

pub fn read(session: &Session) -> Option<Vec<Target>> {
    let Some(raw) = session.metadata.get(KEY) else {
        return Some(vec![]);
    };
    let entries = serde_json::from_str::<Vec<Target>>(raw).ok()?;
    if entries.is_empty() || entries.len() > LIMIT {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    for t in &entries {
        let w = &t.receipt.request;
        if validate(w).is_err() || !seen.insert(key(w)?) {
            return None;
        }
    }
    Some(entries)
}

pub fn accepts(session: &Session, next: &ConditionWait) -> bool {
    let Some(k) = key(next) else { return false };
    if validate(next).is_err() || task_owner(session, next).is_none() {
        return false;
    }
    let Some(items) = read(session) else {
        return false;
    };
    if let Some(prior) = items
        .iter()
        .find(|t| key(&t.receipt.request) == Some(k.clone()))
    {
        let old = &prior.receipt.request;
        old.checkout == next.checkout && old.conditions.iter().all(|c| next.conditions.contains(c))
    } else {
        items.len() < LIMIT
    }
}

// Register the pending record in the same checkpoint as its suspension. A
// cancellation must never restore the previous head's successful evidence.
pub fn register(session: &mut Session, request: &ConditionWait, now: DateTime<Utc>) -> Option<()> {
    if !accepts(session, request) {
        return None;
    }
    let mut items = read(session)?;
    items.retain(|t| key(&t.receipt.request) != key(request));
    items.push(Target {
        owner: task_owner(session, request)?,
        receipt: WaitReceipt {
            request: request.clone(),
            observations: vec![Observation::Pending; request.conditions.len()],
            observed_at: now,
            evidence: Default::default(),
            satisfied: false,
            timed_out: false,
        },
    });
    session
        .metadata
        .insert(KEY.into(), serde_json::to_string(&items).ok()?);
    Some(())
}

pub fn record(session: &mut Session, receipt: WaitReceipt) -> Option<()> {
    let mut items = read(session)?;
    let target = items
        .iter_mut()
        .find(|t| t.receipt.request == receipt.request)?;
    if target.owner != task_owner(session, &receipt.request)?
        || target.receipt.observed_at > receipt.observed_at
    {
        return None;
    }
    target.receipt = receipt;
    session
        .metadata
        .insert(KEY.into(), serde_json::to_string(&items).ok()?);
    Some(())
}

pub fn checked(
    session: &Session,
    now: DateTime<Utc>,
    bindings: &[Binding],
) -> Option<Vec<WaitReceipt>> {
    let mut result = vec![];
    for (i, t) in read(session)?.into_iter().enumerate() {
        let binding = bindings.get(i).copied().unwrap_or(Binding::Unavailable);
        let mut r = t.receipt;
        let fresh = r.observed_at <= now && now - r.observed_at < VALID_FOR;
        let owned = task_owner(session, &r.request).as_deref() == Some(t.owner.as_str());
        let evidence = r
            .request
            .conditions
            .iter()
            .enumerate()
            .all(|(i, c)| !c.kind.forge() || r.evidence.contains_key(&i));
        if !fresh || !owned || !evidence || !crate::status::verified(session, &r, binding) {
            r.satisfied = false;
            if !fresh || !owned || !evidence || binding != Binding::Current {
                r.evidence.clear();
                for value in &mut r.observations {
                    if *value == Observation::Satisfied {
                        *value = if !owned || binding == Binding::Changed {
                            Observation::RevisionChanged
                        } else {
                            Observation::Unavailable
                        };
                    }
                }
            }
        }
        result.push(r);
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{ForgeProof, TaskItem, TaskList};

    #[test]
    fn five_prs_two_repositories_restart_expiry_and_one_changed_head() {
        let now = Utc::now();
        let mut session = Session::new("owner", "local");
        session.task_list = Some(TaskList {
            session_id: session.id.clone(),
            created_at: now,
            updated_at: now,
            title: "deliveries".into(),
            items: (0..5)
                .map(|i| TaskItem {
                    id: format!("task-{i}"),
                    ..Default::default()
                })
                .collect(),
        });
        let plan = |i: usize| -> ConditionWait {
            serde_json::from_value(json!({
            "delivery":true,"delivery_task":format!("task-{i}"),"deadline_ms":3000,"repository":if i<3{"org/one"}else{"org/two"},"checkout":format!("checkout-{i}"),
            "base":"dev","head":"a".repeat(40),"conditions":[{"kind":"ci_passed","target":(i+1).to_string()},{"kind":"review_passed","target":(i+1).to_string()}]
        })).unwrap()
        };
        let mut old = plan(0);
        old.delivery_task = None;
        old.checkout = None;
        old.conditions[1].target = "2".into();
        assert_eq!(validate(&old).unwrap_err(), "Only one PR per revision");
        for i in 0..5 {
            let w = plan(i);
            register(&mut session, &w, now).unwrap();
            let mut r = read(&session).unwrap().pop().unwrap().receipt;
            r.satisfied = true;
            r.observations.fill(Observation::Satisfied);
            for j in 0..2 {
                r.evidence.insert(
                    j,
                    ForgeProof {
                        url: format!(
                            "https://github.com/{}/pull/{}",
                            w.repository.as_ref().unwrap(),
                            i + 1
                        ),
                        merged_at: None,
                        merge_commit: None,
                        closed_at: None,
                    },
                );
            }
            record(&mut session, r).unwrap();
        }
        let mut session: Session = serde_json::from_value(json!(session)).unwrap();
        let mut bindings = [Binding::Current; 5];
        assert!(checked(&session, now, &bindings)
            .unwrap()
            .iter()
            .all(|r| r.satisfied));
        bindings[2] = Binding::Changed;
        let rows = checked(&session, now, &bindings).unwrap();
        assert_eq!(rows.iter().filter(|r| r.satisfied).count(), 4);
        assert!(rows[2].evidence.is_empty());
        assert!(rows[2]
            .observations
            .iter()
            .all(|v| *v == Observation::RevisionChanged));
        assert!(checked(&session, now + VALID_FOR, &bindings)
            .unwrap()
            .iter()
            .all(|r| !r.satisfied));
        let mut new = plan(2);
        new.head = Some("c".repeat(40));
        register(&mut session, &new, now).unwrap();
        assert!(record(&mut session, rows[2].clone()).is_none());
        new.conditions.pop();
        assert!(!accepts(&session, &new));
        let mut outside = plan(1);
        outside.checkout = Some("../outside".into());
        assert!(validate(&outside).is_err());
        session
            .metadata
            .insert(crate::conditions::DELIVERY.into(), "corrupt".into());
        assert!(crate::status::delivery_open(&session, Binding::Current));
        assert_eq!(read(&session).unwrap().len(), 5);
    }
}
