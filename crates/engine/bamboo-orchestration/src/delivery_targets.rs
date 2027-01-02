//! Task-owned delivery requirements. Old PRs keep their original key. Versioned
//! requirements keep stable slots while the bound revision can advance.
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
    // Keep the original deadline and Inbox identity across partial observations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    watch_started_at: Option<DateTime<Utc>>,
    owner: String,
    pub receipt: WaitReceipt,
}

fn task_owner(session: &Session, plan: &ConditionWait) -> Option<String> {
    let id = plan.delivery_task.as_ref()?;
    let list = session.own_task_list()?;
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

#[derive(Clone, PartialEq, Eq, Hash)]
enum Key<'a> {
    Legacy(&'a str, String, &'a str, &'a str),
    Requirement(&'a str, &'a str),
}

fn key(w: &ConditionWait) -> Option<Key<'_>> {
    let task = w.delivery_task.as_deref()?;
    if let Some(spec) = w.delivery_v3.as_ref() {
        return Some(Key::Requirement(task, &spec.id));
    }
    let pr = w
        .conditions
        .iter()
        .find(|c| c.kind.forge() && c.kind != ConditionKind::IssueClosed)?;
    Some(Key::Legacy(
        task,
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
        if next.delivery_v3.is_some() {
            if prior.owner != task_owner(session, next).unwrap_or_default() {
                return false;
            }
            // A process handle is single-use. Retry the same named check
            // after failure or expiry without inheriting its old result.
            if matches!(old.source(), Some(bamboo_domain::DeliverySource::Host {}))
                && old.source() == next.source()
                && old.conditions != next.conditions
            {
                let now = Utc::now();
                let expired = prior.watch_started_at.map_or_else(
                    || now - prior.receipt.observed_at >= VALID_FOR,
                    |start| now - start >= chrono::Duration::milliseconds(old.deadline_ms as i64),
                );
                let terminal = prior.receipt.timed_out
                    || prior
                        .receipt
                        .observations
                        .iter()
                        .any(|v| matches!(v, Observation::Unavailable | Observation::Failed));
                // The key and source already match, and both validated
                // requests contain exactly one process_succeeded predicate.
                return (terminal || expired)
                    && old
                        .delivery_v3
                        .as_ref()
                        .and_then(|prior| prior.revision.checked_add(1))
                        == next.delivery_v3.as_ref().map(|v| v.revision);
            }
            return crate::delivery::retains(old, next);
        }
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
    if request.delivery_v3.is_some() && items.iter().any(|item| item.receipt.request == *request) {
        return Some(());
    }
    items.retain(|t| key(&t.receipt.request) != key(request));
    items.push(Target {
        watch_started_at: (request.delivery_v3.as_ref().is_some_and(|s| s.background)
            && !request.unbound())
        .then_some(now),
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
    store(session, &items)?;
    Some(())
}

fn store(session: &mut Session, items: &[Target]) -> Option<()> {
    let raw = serde_json::to_string(items).ok()?;
    session.set_raw_metadata(KEY, raw);
    if items.iter().any(|t| t.watch_started_at.is_some()) {
        session.set_raw_metadata(bamboo_domain::DELIVERY_WATCH_HINT, "1");
    } else {
        session.metadata.remove(bamboo_domain::DELIVERY_WATCH_HINT);
    }
    Some(())
}

fn observing(r: &WaitReceipt) -> bool {
    r.request.delivery_v3.as_ref().is_some_and(|s| s.background)
        && !r.request.unbound()
        && !r.satisfied
        && !r.timed_out
        && r.observations.len() == r.request.conditions.len()
        && r.observations.contains(&Observation::Pending)
        && r.observations
            .iter()
            .all(|o| matches!(o, Observation::Pending | Observation::Satisfied))
}

pub fn pending(session: &Session) -> Vec<bamboo_domain::ConditionSuspension> {
    read(session)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|t| {
            let registered_at = t.watch_started_at?;
            let request = &t.receipt.request;
            if !observing(&t.receipt) || task_owner(session, request)? != t.owner {
                return None;
            }
            Some(bamboo_domain::ConditionSuspension {
                request: t.receipt.request,
                registered_at,
            })
        })
        .collect()
}

/// An intermediate sample can update the Inspector but cannot retire a watch,
/// extend the deadline, satisfy a requirement, or activate the parent.
pub fn progress(
    session: &mut Session,
    lease: &bamboo_domain::ConditionSuspension,
    sample: &WaitReceipt,
) -> Option<()> {
    if !observing(sample)
        || sample.request != lease.request
        || sample.observed_at >= lease.deadline()
    {
        return None;
    }
    let mut items = read(session)?;
    let target = items
        .iter_mut()
        .find(|t| t.receipt.request == lease.request)?;
    let prior = &target.receipt;
    if target.watch_started_at != Some(lease.registered_at)
        || target.owner != task_owner(session, &lease.request)?
        || !observing(prior)
        || sample.observed_at <= prior.observed_at
        || (sample.observations == prior.observations
            && sample.evidence == prior.evidence
            && sample.observed_at - prior.observed_at < chrono::Duration::minutes(10))
    {
        return None;
    }
    target.receipt = sample.clone();
    store(session, &items)
}

/// A refresh authorizes no new target. Bind it to the exact idle Session,
/// task incarnation and receipt. Recompute under the writer lock on commit.
pub fn refreshable(session: &Session, now: DateTime<Utc>) -> Vec<(String, ConditionWait)> {
    if session.last_run_status().as_deref() != Some("completed")
        || session.has_runtime_wait()
        || session.is_parked_for_planned_update()
        || crate::managed_session::project_worker::progress::pending_input(session).is_some()
    {
        return Vec::new();
    }
    read(session)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|t| {
            let r = &t.receipt;
            let w = &r.request;
            if w.delivery_v3.is_none()
                || w.unbound()
                // A final process outcome is immutable. Re-querying a consumed
                // handle would lose it. A retry needs a fresh revision.
                || (matches!(w.source(), Some(bamboo_domain::DeliverySource::Host {}))
                    && !r.timed_out
                    && matches!(r.observations.as_slice(), [Observation::Satisfied | Observation::Failed]))
                || task_owner(session, w).as_ref() != Some(&t.owner)
                || t.watch_started_at.is_some_and(|at| {
                    now - at < chrono::Duration::milliseconds(w.deadline_ms as i64)
                })
            {
                return None;
            }
            let id = SessionMessageId::stable("delivery-refresh-v3", &json!([t.owner, r]));
            Some((id.to_string(), w.clone()))
        })
        .collect()
}

pub const NOTICE: &str = "delivery_observation_v3";

pub fn notice_id(session: &Session, wait: &bamboo_domain::ConditionSuspension) -> SessionMessageId {
    SessionMessageId::stable(
        NOTICE,
        &json!([
            session.id,
            session.created_at,
            session.conversation_reset,
            wait
        ]),
    )
}

/// Called only during admission of a lifetime-bound Host RuntimeInstruction.
pub fn accept_notice(session: &mut Session, envelope: &bamboo_domain::SessionMessageEnvelope) {
    use bamboo_domain::{SessionMessageBody, SessionMessageSource};
    if !matches!(&envelope.source,SessionMessageSource::Runtime{subsystem} if subsystem==NOTICE) {
        return;
    }
    let SessionMessageBody::RuntimeInstruction(body) = &envelope.body else {
        return;
    };
    if body.instruction != NOTICE {
        return;
    }
    let Some(r) = body
        .data
        .as_ref()
        .and_then(|v| serde_json::from_value::<WaitReceipt>(v.clone()).ok())
    else {
        return;
    };
    if pending(session)
        .iter()
        .any(|w| w.request == r.request && notice_id(session, w) == envelope.id)
    {
        let _ = record(session, r);
    }
}

pub fn record(session: &mut Session, receipt: WaitReceipt) -> Option<()> {
    let mut items = read(session)?;
    let target = items
        .iter_mut()
        .find(|t| t.receipt.request == receipt.request)?;
    if receipt.request.unbound()
        || target.owner != task_owner(session, &receipt.request)?
        || target.receipt.observed_at > receipt.observed_at
    {
        return None;
    }
    target.watch_started_at = None;
    target.receipt = receipt;
    store(session, &items)?;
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
        if observing(&r)
            && t.watch_started_at.is_some_and(|at| {
                now - at >= chrono::Duration::milliseconds(r.request.deadline_ms as i64)
            })
        {
            r.timed_out = true;
        }
        let fresh = r.observed_at <= now && now - r.observed_at < VALID_FOR;
        let owned = task_owner(session, &r.request).as_deref() == Some(t.owner.as_str());
        let evidence = r
            .request
            .conditions
            .iter()
            .enumerate()
            .all(|(i, c)| !c.kind.forge() || r.evidence.contains_key(&i));
        if !fresh
            || !owned
            || !evidence
            || binding != Binding::Current
            || !crate::status::verified(session, &r, binding)
        {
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

    fn root(now: DateTime<Utc>) -> Session {
        let mut s = Session::new("root", "local");
        s.task_list = Some(TaskList::at(
            s.id.clone(),
            "Release".into(),
            vec![TaskItem {
                id: "ship".into(),
                ..Default::default()
            }],
            now,
        ));
        s
    }
    #[test]
    fn host_retry_requires_failure_and_next_revision_and_discards_stale_results() {
        let now = Utc::now();
        let mut s = root(now);
        let check = |revision, target: &str| {
            serde_json::from_value::<ConditionWait>(json!({
            "delivery":true,"delivery_task":"ship","deadline_ms":15000,
            "delivery_v3":{"id":"check","revision":revision,"background":true,"source":{"provider":"host"}},
            "conditions":[{"kind":"process_succeeded","target":target}]
        })).unwrap()
        };
        let first = check(1, "first");
        register(&mut s, &first, now).unwrap();
        assert!(!accepts(&s, &check(2, "second")));
        let old =
            crate::conditions::decision(&first, vec![Observation::Failed], now, false).unwrap();
        record(&mut s, old.clone()).unwrap();
        assert!(!accepts(&s, &check(1, "second")));
        assert!(!accepts(&s, &check(3, "second")));
        register(&mut s, &check(2, "second"), now).unwrap();
        assert!(record(&mut s, old).is_none());
        assert_eq!(pending(&s).len(), 1);
        assert_eq!(pending(&s)[0].request, check(2, "second"));
    }

    fn confirm_checks(s: &mut Session, now: DateTime<Utc>) {
        for id in ["build", "test"] {
            let check: ConditionWait = serde_json::from_value(json!({
                "delivery":true,"delivery_task":"ship","deadline_ms":15000,
                "delivery_v3":{"id":id,"revision":1,"source":{"provider":"host"}},
                "conditions":[{"kind":"process_succeeded","target":id}]
            }))
            .unwrap();
            register(s, &check, now).unwrap();
            let receipt =
                crate::conditions::decision(&check, vec![Observation::Satisfied], now, false)
                    .unwrap();
            record(s, receipt).unwrap();
        }
    }

    #[test]
    fn confirmed_checks_identify_the_unfinished_delivery_task_once() {
        let now = Utc::now();
        let mut s = root(now);
        s.set_last_run_status("completed");
        s.task_list.as_mut().unwrap().items[0].completion_criteria = vec!["verify release".into()];
        confirm_checks(&mut s, now);
        let assess = |s: &Session| {
            crate::status::assess_targets(s, now, Binding::Current, &[Binding::Current; 2])
        };
        let pending = assess(&s);
        assert!(pending.open);
        let view = pending.snapshot;
        assert_eq!(view["delivery_status"], "completed_with_open_loops");
        assert_eq!(view["delivery_targets"][0]["satisfied"], true);
        assert_eq!(view["delivery_targets"][1]["satisfied"], true);
        assert_eq!(view["pending_delivery_tasks"], json!(["ship"]));
        let partial = crate::status::checked_targets(
            &s,
            now,
            Binding::Current,
            &[Binding::Unavailable, Binding::Current],
        );
        assert_eq!(partial["delivery_targets"][0]["satisfied"], false);
        assert_eq!(partial["pending_delivery_tasks"], json!(["ship"]));
        let stale = crate::status::assess_targets(
            &s,
            now + VALID_FOR,
            Binding::Current,
            &[Binding::Current; 2],
        );
        assert!(stale.open);
        assert!(stale.snapshot.get("pending_delivery_tasks").is_none());
        s.task_list.as_mut().unwrap().items[0].status = bamboo_domain::TaskItemStatus::Completed;
        let done = assess(&s);
        assert!(!done.open);
        assert_eq!(done.snapshot["delivery_status"], "verified");
        assert!(done.snapshot.get("pending_delivery_tasks").is_none());
    }

    #[test]
    fn confirmed_checks_still_wait_for_the_delivery_group_children() {
        let now = Utc::now();
        let mut s = root(now);
        let items = &mut s.task_list.as_mut().unwrap().items;
        items[0].status = bamboo_domain::TaskItemStatus::Completed;
        items.push(TaskItem {
            id: "publish".into(),
            parent_id: Some("ship".into()),
            ..Default::default()
        });
        confirm_checks(&mut s, now);
        let view =
            crate::status::checked_targets(&s, now, Binding::Current, &[Binding::Current; 2]);
        assert_eq!(view["delivery_status"], "awaiting_evidence");
        assert_eq!(view["pending_delivery_tasks"], json!(["ship"]));
    }

    fn mr(instance: &str, id: &str) -> ConditionWait {
        serde_json::from_value(json!({
            "delivery":true,"delivery_task":"ship","deadline_ms":60000,"repository":"org/mobile/app",
            "base":"dev","head":"a".repeat(40),
            "delivery_v3":{"id":id,"revision":1,"background":true,"source":{"provider":"gitlab","instance":instance,"project_id":9}},
            "conditions":[{"kind":"checks_passed","target":"38"},{"kind":"change_merged","target":"38"}]
        })).unwrap()
    }

    #[test]
    fn mixed_targets_require_every_instance_and_reject_stale_results() {
        let now = Utc::now();
        let mut session = root(now);
        let a = mr("gitlab.com", "a");
        let b = mr("git.example:8443/git", "b");
        for request in [&a, &b] {
            register(&mut session, request, now).unwrap();
            register(&mut session, request, now).unwrap();
        }
        session = serde_json::from_value(json!(session)).unwrap();
        let rows = read(&session).unwrap();
        assert_eq!(rows.len(), 2);
        for (index, t) in rows.iter().enumerate() {
            let mut r = t.receipt.clone();
            r.satisfied = true;
            r.observations.fill(Observation::Satisfied);
            for i in 0..2 {
                r.evidence.insert(
                    i,
                    ForgeProof {
                        url: "https://example.invalid/merge_requests/38".into(),
                        deployment: None,
                        detail: None,
                        merged_at: Some(now),
                        merge_commit: Some("a".repeat(40)),
                        closed_at: None,
                    },
                );
            }
            record(&mut session, r).unwrap();
            let status = crate::status::checked_targets(
                &session,
                now,
                Binding::Unavailable,
                &[Binding::Current; 2],
            );
            assert_eq!(
                status["delivery_status"],
                if index == 0 {
                    "awaiting_evidence"
                } else {
                    "verified"
                }
            );
        }
        let mut next = b.clone();
        next.head = Some("b".repeat(40));
        assert!(!accepts(&session, &next));
        next.delivery_v3.as_mut().unwrap().revision = 2;
        register(&mut session, &next, now).unwrap();
        assert!(record(&mut session, rows[1].receipt.clone()).is_none());
        let result = checked(&session, now, &[Binding::Current; 2]).unwrap();
        assert!(result[0].satisfied && !result[1].satisfied);
        next.delivery_v3.as_mut().unwrap().revision = 3;
        next.conditions.pop();
        assert!(!accepts(&session, &next));
        let mut wrong = mr("git.other", "b");
        wrong.delivery_v3.as_mut().unwrap().revision = 3;
        assert!(!accepts(&session, &wrong));
        // A future/unknown requirement must block the complete set, including writes.
        let old = session
            .metadata
            .get(KEY)
            .unwrap()
            .replace("delivery_v3", "delivery_v4");
        session.metadata.insert(KEY.into(), old);
        assert!(read(&session).is_none());
        assert!(!accepts(&session, &a));
        assert_eq!(
            crate::status::checked_targets(&session, now, Binding::Current, &[])["delivery_status"],
            "awaiting_evidence"
        );
    }

    #[test]
    fn unbound_to_bound_preserves_capacity_and_ownership() {
        let now = Utc::now();
        let mut session = root(now);
        let mut unbound = mr("gitlab.com", "a");
        unbound.head = None;
        for c in &mut unbound.conditions {
            c.target = "unbound".into()
        }
        register(&mut session, &unbound, now).unwrap();
        let mut bound = mr("gitlab.com", "a");
        bound.delivery_v3.as_mut().unwrap().revision = 2;
        register(&mut session, &bound, now).unwrap();
        assert!(!accepts(&session, &unbound));
        for i in 1..LIMIT {
            register(&mut session, &mr("gitlab.com", &format!("r{i}")), now).unwrap();
        }
        assert_eq!(read(&session).unwrap().len(), 16);
        assert!(!accepts(&session, &mr("gitlab.com", "next")));
        session.task_list.as_mut().unwrap().items[0].description = "new task".into();
        assert!(!accepts(&session, &bound));
    }

    #[test]
    fn progress_survives_restart_without_sliding_the_deadline_or_completing_the_target() {
        let now = Utc::now();
        let mut s = root(now);
        s.set_last_run_status("completed");
        let w = mr("gitlab.com", "a");
        register(&mut s, &w, now).unwrap();
        let watch = pending(&s).remove(0);
        let mut r = read(&s).unwrap().remove(0).receipt;
        r.observed_at = now + chrono::Duration::seconds(50);
        r.observations[0] = Observation::Satisfied;
        for i in 0..2 {
            r.evidence.insert(
                i,
                ForgeProof {
                    url: "https://gitlab.com/org/mobile/app/-/merge_requests/38".into(),
                    deployment: None,
                    detail: (i == 1).then_some(bamboo_domain::DeliveryDetail::RateLimited),
                    merged_at: None,
                    merge_commit: None,
                    closed_at: None,
                },
            );
        }
        progress(&mut s, &watch, &r).unwrap();
        s = serde_json::from_value(json!(s)).unwrap();
        assert_eq!(pending(&s), vec![watch.clone()]);
        assert_eq!(
            checked(&s, r.observed_at, &[Binding::Current]).unwrap(),
            vec![r.clone()]
        );
        r.observed_at += chrono::Duration::seconds(1);
        assert!(progress(&mut s, &watch, &r).is_none());
        r.observations[1] = Observation::Satisfied;
        assert!(progress(&mut s, &watch, &r).is_none());
        let expired = now + chrono::Duration::seconds(61);
        assert!(checked(&s, expired, &[Binding::Current]).unwrap()[0].timed_out);
        assert_eq!(refreshable(&s, expired).len(), 1);
        let mut next = w;
        next.delivery_v3.as_mut().unwrap().revision += 1;
        register(&mut s, &next, expired).unwrap();
        r.observations[1] = Observation::Pending;
        assert!(progress(&mut s, &watch, &r).is_none());
    }

    #[test]
    fn single_target_refresh_is_fenced_by_the_idle_session_and_receipt() {
        let now = Utc::now();
        let mut session = root(now);
        session.set_last_run_status("completed");
        let w = mr("gitlab.com", "a");
        register(&mut session, &w, now).unwrap();
        assert!(refreshable(&session, now).is_empty());
        let after = now + chrono::Duration::seconds(61);
        let token = refreshable(&session, after)[0].0.clone();
        assert!(checked(&session, after, &[Binding::Current]).unwrap()[0].timed_out);
        let mut r = read(&session).unwrap().remove(0).receipt;
        r.observed_at = after;
        record(&mut session, r).unwrap();
        assert!(pending(&session).is_empty());
        assert_ne!(token, refreshable(&session, after)[0].0);
        session.set_last_run_status("running");
        assert!(refreshable(&session, after).is_empty());
    }

    #[test]
    fn match_exact_origins_before_credentials() {
        use crate::delivery::origin_matches;
        let w = mr("git.example:8443/git", "a");
        assert!(origin_matches(
            "https://git.example:8443/git/org/mobile/app.git",
            &w
        ));
        for raw in [
            "https://git.example/git/org/mobile/app",
            "https://git.example:8443/org/mobile/app",
            "https://git.example:8443/git/org/mobile/app?x",
            "https://git.example.evil:8443/git/org/mobile/app",
            "git@alias:git/org/mobile/app.git",
            "https://git.example:8443/git/../git/org/mobile/app.git",
        ] {
            assert!(!origin_matches(raw, &w), "{raw}");
        }
        let w = mr("gitlab.com", "a");
        assert!(origin_matches("git@gitlab.com:org/mobile/app.git", &w));
        for host in [
            "https://git.example",
            "gitlab.com@evil",
            "a/../b",
            "a?token=x",
            "a#f",
            "gitlab.com/",
        ] {
            assert!(validate(&mr(host, "a")).is_err(), "{host}");
        }
    }

    #[test]
    fn five_prs_two_repositories_restart_expiry_and_one_changed_head() {
        let now = Utc::now();
        let mut session = Session::new("owner", "local");
        session.task_list = Some(TaskList::at(
            session.id.clone(),
            "deliveries".into(),
            (0..5)
                .map(|i| TaskItem {
                    id: format!("task-{i}"),
                    ..Default::default()
                })
                .collect(),
            now,
        ));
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
                        deployment: None,
                        detail: None,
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
