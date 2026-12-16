//! Offline validation and persistence for an explicitly Host-bound Actions run.
//! The caller must authorize project membership and authenticate the API responses.
//! Session/task ownership and exact target identity are rechecked here.
use super::{read, refreshable, store};
use bamboo_domain::{ConditionKind, ConditionWait, DeliverySource, Session};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub project_id: bamboo_domain::ProjectId,
    pub session_id: String,
    /// Host-issued reference covering the existing task owner and ordinary receipt.
    pub reference: String,
    pub repository: String,
    pub repository_id: u64,
    pub workflow_id: u64,
    pub run_id: u64,
    pub head: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Conclusion {
    Success,
    Failure,
    Cancelled,
    TimedOut,
    Neutral,
    Skipped,
    ActionRequired,
    Stale,
    StartupFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Sample {
    binding: Binding,
    highest_attempt: Option<u64>,
    conclusion: Option<Conclusion>,
    observed_at: DateTime<Utc>,
}

/// An invalid optional extension must not make a historical delivery unreadable.
pub(super) fn read_optional<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Sample>, D::Error> {
    Ok(serde_json::from_value(Value::deserialize(d)?).ok())
}

/// An in-process observation ticket. It cannot be constructed by deserializing client JSON.
pub struct Capture {
    sample: Sample,
    prior: Option<Sample>,
}

impl Binding {
    fn same_run(&self, other: &Self) -> bool {
        self.project_id == other.project_id
            && self.session_id == other.session_id
            && self.repository == other.repository
            && self.repository_id == other.repository_id
            && self.workflow_id == other.workflow_id
            && self.run_id == other.run_id
            && self.head == other.head
    }

    fn plan(&self, session: &Session, now: DateTime<Utc>) -> Option<ConditionWait> {
        if self.session_id != session.id
            || [self.repository_id, self.workflow_id, self.run_id].contains(&0)
        {
            return None;
        }
        refreshable(session, now)
            .into_iter()
            .find_map(|(reference, plan)| {
                (reference == self.reference
                    && matches!(plan.source(), Some(DeliverySource::Github {}))
                    && plan
                        .conditions
                        .iter()
                        .any(|c| c.kind == ConditionKind::CiPassed)
                    && plan.repository.as_deref() == Some(self.repository.as_str())
                    && plan.head.as_deref() == Some(self.head.as_str()))
                .then_some(plan)
            })
    }

    fn run_attempt(&self, row: &Value) -> Option<u64> {
        if row["repository"]["id"].as_u64() != Some(self.repository_id)
            || !row["repository"]["full_name"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case(&self.repository))
            || row["head_repository"]["id"].as_u64() != Some(self.repository_id)
            || row["head_sha"].as_str() != Some(self.head.as_str())
            || row["workflow_id"].as_u64() != Some(self.workflow_id)
            || row["id"].as_u64() != Some(self.run_id)
        {
            return None;
        }
        row["run_attempt"].as_u64().filter(|a| *a > 0)
    }
}

impl Capture {
    /// Start before the Host obtains the PR, current run and attempt detail.
    /// No opt-in or a foreign target returns None without touching the Session.
    pub fn begin(session: &Session, binding: Option<&Binding>, now: DateTime<Utc>) -> Option<Self> {
        let binding = binding?;
        let plan = binding.plan(session, now)?;
        let prior = read(session)?
            .into_iter()
            .find(|t| t.receipt.request == plan)?
            .github_attempt;
        if prior
            .as_ref()
            .is_some_and(|old| !old.binding.same_run(binding))
        {
            return None;
        }
        Some(Self {
            sample: Sample {
                binding: binding.clone(),
                highest_attempt: None,
                conclusion: None,
                observed_at: now,
            },
            prior,
        })
    }

    /// Called under the existing session writer lock with official response bodies.
    /// Missing bodies can invalidate evidence, but cannot reset its high-water mark.
    pub fn record(
        mut self,
        session: &mut Session,
        pr: &Value,
        latest: &Value,
        detail: &Value,
    ) -> Option<()> {
        let binding = &self.sample.binding;
        let plan = binding.plan(session, Utc::now())?;
        let number = plan
            .conditions
            .iter()
            .find(|c| c.kind == ConditionKind::CiPassed)?
            .target
            .parse::<u64>()
            .ok()?;
        if pr["number"].as_u64() == Some(number)
            && pr["base"]["repo"]["id"].as_u64() == Some(binding.repository_id)
            && pr["head"]["repo"]["id"].as_u64() == Some(binding.repository_id)
            && pr["base"]["ref"].as_str() == plan.base.as_deref()
            && pr["head"]["sha"].as_str() == Some(binding.head.as_str())
        {
            self.sample.highest_attempt = binding.run_attempt(latest);
            if self.sample.highest_attempt.is_some()
                && binding.run_attempt(detail) == self.sample.highest_attempt
                && latest["status"] == "completed"
                && detail["status"] == "completed"
                && latest["conclusion"] == detail["conclusion"]
            {
                self.sample.conclusion = serde_json::from_value(detail["conclusion"].clone()).ok();
            }
        }
        let mut items = read(session)?;
        let slot = &mut items
            .iter_mut()
            .find(|t| t.receipt.request == plan)?
            .github_attempt;
        if let Some(old) = slot.as_ref() {
            if !old.binding.same_run(binding) {
                return None;
            }
            if self.sample.highest_attempt.is_some()
                && self.sample.highest_attempt < old.highest_attempt
            {
                return None;
            }
            if Some(old) != self.prior.as_ref()
                && self.sample.highest_attempt <= old.highest_attempt
            {
                return None;
            }
            self.sample.highest_attempt = self.sample.highest_attempt.max(old.highest_attempt);
        }
        *slot = Some(self.sample);
        store(session, &items)
    }
}

/// Returns only a fresh, completed observation for the exact Host binding.
pub fn project(
    session: &Session,
    binding: Option<&Binding>,
    now: DateTime<Utc>,
) -> Option<(u64, Conclusion)> {
    let binding = binding?;
    let plan = binding.plan(session, now)?;
    let s = read(session)?
        .into_iter()
        .find(|t| t.receipt.request == plan)?
        .github_attempt?;
    if s.binding != *binding || s.observed_at > now || now - s.observed_at >= super::VALID_FOR {
        return None;
    }
    Some((s.highest_attempt.filter(|n| *n > 0)?, s.conclusion?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{TaskItem, TaskList};
    use serde_json::json;

    const SHA: &str = "9157f95ac8fed86df847d691d54b2e29e3269082";

    fn fixture() -> (Session, Binding, Value) {
        let now = Utc::now();
        let mut session = Session::new("owner", "local");
        session.set_last_run_status("completed");
        session.task_list = Some(TaskList {
            session_id: session.id.clone(),
            created_at: now,
            updated_at: now,
            title: "CI".into(),
            items: vec![TaskItem {
                id: "ship".into(),
                ..Default::default()
            }],
        });
        let plan: ConditionWait = serde_json::from_value(json!({
            "delivery":true,"delivery_task":"ship","deadline_ms":60000,"repository":"bigduu/Bamboo-agent",
            "base":"dev","head":SHA,"delivery_v3":{"id":"ci","revision":1,"source":{"provider":"github"}},
            "conditions":[{"kind":"ci_passed","target":"3995"}]
        })).unwrap();
        super::super::register(&mut session, &plan, now).unwrap();
        let binding = Binding {
            project_id: bamboo_domain::ProjectId::parse("project").unwrap(),
            session_id: session.id.clone(),
            reference: refreshable(&session, now)[0].0.clone(),
            repository: "bigduu/Bamboo-agent".into(),
            repository_id: 1164779771,
            workflow_id: 237621118,
            run_id: 49215543647,
            head: SHA.into(),
        };
        let pr = json!({"number":3995,"base":{"ref":"dev","repo":{"id":binding.repository_id}},
            "head":{"sha":SHA,"repo":{"id":binding.repository_id}}});
        (session, binding, pr)
    }

    // Reduced offline response shapes for #3995. Counterexamples deliberately mutate them.
    fn run(attempt: u64, result: &str) -> Value {
        json!({"id":49215543647_u64,"workflow_id":237621118,"run_attempt":attempt,
            "repository":{"id":1164779771,"full_name":"bigduu/Bamboo-agent"},
            "head_repository":{"id":1164779771},"head_sha":SHA,"status":"completed","conclusion":result})
    }
    fn begin(s: &Session, b: &Binding) -> Capture {
        Capture::begin(s, Some(b), Utc::now()).unwrap()
    }

    #[test]
    fn persists_newest_attempt_and_rejects_late_failure() {
        let (mut s, b, pr) = fixture();
        let before = super::super::read(&s).unwrap().remove(0).receipt;
        let failed = run(1, "failure");
        let passed = run(2, "success");
        begin(&s, &b).record(&mut s, &pr, &failed, &failed).unwrap();
        assert_eq!(
            project(&s, Some(&b), Utc::now()),
            Some((1, Conclusion::Failure))
        );
        let late = begin(&s, &b);
        begin(&s, &b).record(&mut s, &pr, &passed, &passed).unwrap();
        assert!(late.record(&mut s, &pr, &failed, &failed).is_none());
        assert!(begin(&s, &b)
            .record(&mut s, &pr, &failed, &failed)
            .is_none());
        let reopened: Session = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
        assert_eq!(
            project(&reopened, Some(&b), Utc::now()),
            Some((2, Conclusion::Success))
        );
        assert_eq!(super::super::read(&reopened).unwrap()[0].receipt, before);
    }

    #[test]
    fn missing_evidence_cannot_erase_newer_sample_or_resurrect_old_green() {
        let (mut s, b, pr) = fixture();
        let passed = run(2, "success");
        let old = begin(&s, &b);
        begin(&s, &b).record(&mut s, &pr, &passed, &passed).unwrap();
        assert!(old
            .record(&mut s, &pr, &Value::Null, &Value::Null)
            .is_none());
        begin(&s, &b)
            .record(&mut s, &pr, &passed, &Value::Null)
            .unwrap();
        assert_eq!(project(&s, Some(&b), Utc::now()), None);
        assert!(begin(&s, &b)
            .record(&mut s, &pr, &run(1, "success"), &run(1, "success"))
            .is_none());
    }

    #[test]
    fn mismatched_run_pr_head_and_attempt_are_unknown() {
        let (mut s, b, pr) = fixture();
        let good = run(2, "success");
        for (key, bad) in [
            ("head_sha", json!("0".repeat(40))),
            ("workflow_id", json!(1)),
            ("id", json!(1)),
            ("repository", json!({"id":1,"full_name":b.repository})),
            ("head_repository", json!({"id":1})),
            ("run_attempt", json!(1)),
            ("status", json!("in_progress")),
            ("conclusion", json!("failure")),
        ] {
            let mut detail = good.clone();
            detail[key] = bad;
            begin(&s, &b).record(&mut s, &pr, &good, &detail).unwrap();
            assert_eq!(project(&s, Some(&b), Utc::now()), None, "{key}");
        }
        let mut moved = pr;
        moved["head"]["sha"] = json!("0".repeat(40));
        begin(&s, &b).record(&mut s, &moved, &good, &good).unwrap();
        assert_eq!(project(&s, Some(&b), Utc::now()), None);
    }

    #[test]
    fn owner_reference_and_opt_in_fence_persistence_and_projection() {
        let (mut s, b, pr) = fixture();
        let good = run(2, "success");
        assert!(Capture::begin(&s, None, Utc::now()).is_none());
        assert!(!s.metadata[super::super::KEY].contains("github_attempt"));
        begin(&s, &b).record(&mut s, &pr, &good, &good).unwrap();
        let before = s.metadata.clone();
        assert_eq!(project(&s, None, Utc::now()), None);
        for foreign in [
            Binding {
                project_id: bamboo_domain::ProjectId::parse("other").unwrap(),
                ..b.clone()
            },
            Binding {
                session_id: "other".into(),
                ..b.clone()
            },
            Binding {
                reference: "other".into(),
                ..b.clone()
            },
        ] {
            assert_eq!(project(&s, Some(&foreign), Utc::now()), None);
            assert!(Capture::begin(&s, Some(&foreign), Utc::now()).is_none());
        }
        assert_eq!(
            project(&s, Some(&b), Utc::now() + chrono::Duration::minutes(16)),
            None
        );
        assert_eq!(s.metadata, before);
        let saved = begin(&s, &b);
        s.task_list.as_mut().unwrap().items[0].description = "different owner incarnation".into();
        assert!(saved.record(&mut s, &pr, &good, &good).is_none());
    }

    #[test]
    fn ordinary_receipt_refresh_preserves_attempt_order_for_the_same_target() {
        let (mut s, mut binding, pr) = fixture();
        let good = run(2, "success");
        begin(&s, &binding)
            .record(&mut s, &pr, &good, &good)
            .unwrap();
        let mut receipt = read(&s).unwrap().remove(0).receipt;
        receipt.observed_at += chrono::Duration::milliseconds(1);
        super::super::record(&mut s, receipt).unwrap();
        assert!(project(&s, Some(&binding), Utc::now()).is_none());
        binding.reference = refreshable(&s, Utc::now())[0].0.clone();
        let old = run(1, "failure");
        assert!(begin(&s, &binding)
            .record(&mut s, &pr, &old, &old)
            .is_none());
        begin(&s, &binding)
            .record(&mut s, &pr, &good, &good)
            .unwrap();
        assert_eq!(
            project(&s, Some(&binding), Utc::now()),
            Some((2, Conclusion::Success))
        );
    }

    #[test]
    fn corrupt_optional_extension_preserves_ordinary_target() {
        let (mut s, b, _) = fixture();
        let mut rows: Value = serde_json::from_str(&s.metadata[super::super::KEY]).unwrap();
        rows[0]["github_attempt"] = json!({"unexpected":true});
        s.metadata
            .insert(super::super::KEY.into(), rows.to_string());
        assert!(super::super::read(&s).is_some());
        assert_eq!(project(&s, Some(&b), Utc::now()), None);
    }
}
