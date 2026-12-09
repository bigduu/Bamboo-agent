//! Engine-owned decisions for starting and inspecting a runner's child wait.
//! Persisted records, expiry receipts and the locked commit checks are separate:
//! a watchdog action does not establish that the wait can still be committed.

use bamboo_domain::{ChildWaitPolicy, WaitingForChildrenState};
use chrono::{DateTime, TimeDelta, Utc};

const RUNNER_CHILD_WAIT_LEASE: TimeDelta = TimeDelta::hours(6);

pub(crate) fn runner_wait(
    child_ids: Vec<String>,
    wait_for: ChildWaitPolicy,
    registered_at: DateTime<Utc>,
) -> WaitingForChildrenState {
    WaitingForChildrenState::with_deadline(
        child_ids,
        wait_for,
        registered_at,
        Some(registered_at + RUNNER_CHILD_WAIT_LEASE),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WatchdogAction {
    EmptyWait,
    LeaseExpired,
    ObserveChildren,
}

pub(super) fn watchdog_action(
    wait: &WaitingForChildrenState,
    now: DateTime<Utc>,
) -> WatchdogAction {
    if wait.child_session_ids.is_empty() {
        WatchdogAction::EmptyWait
    } else if wait.timeout_at.is_some_and(|deadline| now >= deadline) {
        WatchdogAction::LeaseExpired
    } else {
        WatchdogAction::ObserveChildren
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock() -> DateTime<Utc> {
        DateTime::from_timestamp(1_760_000_000, 0).unwrap()
    }

    #[test]
    fn runner_wait_preserves_legacy_persisted_shape_and_deadline() {
        let now = clock();
        for policy in [
            ChildWaitPolicy::All,
            ChildWaitPolicy::Any,
            ChildWaitPolicy::FirstError,
        ] {
            let children = vec!["child-b".into(), "child-a".into()];
            let legacy = WaitingForChildrenState::for_children(children.clone(), policy, now);
            let current = runner_wait(children, policy, now);
            assert_eq!(current, legacy);
            assert_eq!(current.timeout_at, Some(now + TimeDelta::hours(6)));
        }
    }

    #[test]
    fn watchdog_distinguishes_empty_expired_and_unbounded_waits() {
        let at = clock();
        for (children, deadline, expected) in [
            (vec![], None, WatchdogAction::EmptyWait),
            (vec![], Some(at), WatchdogAction::EmptyWait),
            (vec!["child".into()], None, WatchdogAction::ObserveChildren),
            (
                vec!["child".into()],
                Some(at + TimeDelta::milliseconds(1)),
                WatchdogAction::ObserveChildren,
            ),
            (vec!["child".into()], Some(at), WatchdogAction::LeaseExpired),
            (
                vec!["child".into()],
                Some(at - TimeDelta::milliseconds(1)),
                WatchdogAction::LeaseExpired,
            ),
        ] {
            let wait = WaitingForChildrenState::with_deadline(
                children,
                ChildWaitPolicy::All,
                at,
                deadline,
            );
            assert_eq!(watchdog_action(&wait, at), expected);
        }
    }
}
