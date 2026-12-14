use super::*;
use crate::runtime::AgentStatus;

struct WorkOwner {
    managed: bool,
    stall_first_check: AtomicBool,
}

#[async_trait::async_trait]
impl ExternalChildRunner for WorkOwner {
    async fn owns_current_native_work(&self, _: &str, _: &str, _: DateTime<Utc>) -> bool {
        if self.stall_first_check.swap(false, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        self.managed
    }

    async fn should_handle(&self, _: &Session) -> bool {
        unreachable!()
    }

    async fn execute_external_child(
        &self,
        _: &mut Session,
        _: &SpawnJob,
        _: mpsc::Sender<AgentEvent>,
        _: CancellationToken,
    ) -> crate::runtime::runner::Result<()> {
        unreachable!()
    }
}

#[tokio::test(start_paused = true)]
async fn watchdog_warns_once_before_an_enforced_total_deadline() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        Ordinary,
        ExemptWork,
        ExplicitWork,
        Completed,
        AlreadyExpired,
        SlowWarningCheck,
    }
    use Case::*;
    for case in [
        Ordinary,
        ExemptWork,
        ExplicitWork,
        Completed,
        AlreadyExpired,
        SlowWarningCheck,
    ] {
        let managed = matches!(case, ExemptWork | ExplicitWork);
        let completed = matches!(case, Completed);
        let expired = matches!(case, AlreadyExpired);
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(std::sync::Mutex::new(log.reopen().unwrap()))
            .finish();
        let _capture = tracing::subscriber::set_default(subscriber);
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        runner.last_event_at = Some(Utc::now());
        let owner = Arc::new(WorkOwner {
            managed,
            stall_first_check: AtomicBool::new(matches!(case, SlowWarningCheck)),
        });
        let target = ChildWatchdogTarget {
            parent_session_id: "parent".into(),
            child_session_id: "child".into(),
            child_birth: Utc::now(),
            run_id: runner.run_id.clone(),
            runtime: owner.clone(),
        };
        let cancel = runner.cancel_token.clone();
        let runners = Arc::new(RwLock::new(HashMap::from([("child".to_string(), runner)])));
        let reason = Arc::new(RwLock::new(None));
        let policy = ChildWatchdogPolicy {
            check_interval_secs: 1,
            total_is_explicit: matches!(case, ExplicitWork),
            ..Default::default()
        };
        let mut watch = std::pin::pin!(watch_child_liveness(
            target,
            runners.clone(),
            cancel.clone(),
            reason.clone(),
            CancellationToken::new(),
            policy,
        ));
        assert!(futures::poll!(&mut watch).is_pending());
        // Drive Tokio's polling cadence separately from the runner's UTC age.
        for age in [2700, 2880, 3300, 3600] {
            // Expiry must win on the next tick even if the warning's
            // ownership lookup is still waiting on its two-second timeout.
            if matches!(case, SlowWarningCheck) && age == 3300 {
                continue;
            }
            let age = if expired { 3600 } else { age };
            {
                let mut guard = runners.write().await;
                let runner = guard.get_mut("child").unwrap();
                runner.started_at = Utc::now() - chrono::Duration::seconds(age);
                if completed && age >= 2880 {
                    runner.status = AgentStatus::Completed;
                }
            }
            tokio::time::advance(Duration::from_secs(1)).await;
            let finished = futures::poll!(&mut watch).is_ready();
            let output = std::fs::read_to_string(log.path()).unwrap();
            let warnings: Vec<_> = output
                .lines()
                .filter(|line| line.contains("child session approaching total timeout"))
                .collect();
            let enforced = !matches!(case, ExemptWork);
            if age >= 2880 {
                assert!(!owner.stall_first_check.load(Ordering::SeqCst));
            }
            let expected = matches!(case, Ordinary | ExplicitWork) && age >= 2880;
            assert_eq!(
                warnings.len(),
                usize::from(expected),
                "{case:?} age={age}: {output}"
            );
            if let Some(line) = warnings.first() {
                for field in [
                    "WARN",
                    "parent_session_id=parent",
                    "child_session_id=child",
                    "elapsed_secs=",
                    "max_total_secs=3600",
                ] {
                    assert!(line.contains(field), "{line}");
                }
            }
            let timed_out = enforced && !completed && age >= 3600;
            assert_eq!(cancel.is_cancelled(), timed_out);
            assert_eq!(reason.read().await.is_some(), timed_out);
            assert_eq!(finished, timed_out || (completed && age >= 2880));
            if finished {
                break;
            }
        }
    }
}

#[test]
fn warning_window_rounds_up_and_excludes_expiry() {
    for limit in [1, 4, 5, 11, 3600, i64::MAX] {
        let policy = ChildWatchdogPolicy {
            max_total_secs: limit,
            ..Default::default()
        };
        let threshold = (limit as u128 * 4).div_ceil(5) as i64;
        assert!(!policy.in_total_warning_window(threshold - 1));
        assert_eq!(policy.in_total_warning_window(threshold), threshold < limit);
        assert!(!policy.in_total_warning_window(limit));
    }
}
