//! Publish the Host identity before the running snapshot. Native setup
//! failures require a separate stop proof before the registration may drop.
use super::*;
use bamboo_agent_core::Session;

pub(super) enum StartFailure {
    Local {
        error: std::io::Error,
        panicked: bool,
    },
    Unbound(std::io::Error),
    PendingDelivery(std::io::Error),
}

fn classify(
    error: std::io::Error,
    local: bool,
    panicked: bool,
    host_bound: bool,
    retired_pending: bool,
) -> Result<(), StartFailure> {
    if local {
        return Err(StartFailure::Local { error, panicked });
    }
    if !host_bound
        || error
            .get_ref()
            .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>())
    {
        return Err(StartFailure::Unbound(error));
    }
    if retired_pending {
        return Err(StartFailure::PendingDelivery(error));
    }
    // A legacy Host with an existing binding and no old delivery can run
    // through an ordinary snapshot I/O failure.
    Ok(())
}

pub(super) async fn publish(
    ctx: &SpawnContext,
    job: &SpawnJob,
    session: &mut Session,
    run_id: &str,
    startup: Option<&ChildStartup>,
    local_backend: bool,
    startup_cancel: CancellationToken,
) -> Result<(), StartFailure> {
    let mut host_bound = false;
    let publish_running = async {
        // Backend refusal has not started this Run. Bind only after successful
        // preparation; a binding failure uses the existing exact pre-launch
        // cleanup path below instead of leaving an ownerless running marker.
        let mut bound = ctx.agent.storage().begin_host_run(session, run_id).await;
        if let Err(error) = &bound {
            // This operation is idempotent for the exact Host run. Repeating
            // it here preserves the Actor writer and cannot start a new task.
            if local_backend
                && !startup_cancel.is_cancelled()
                && startup.is_some_and(|startup| {
                    startup.retry_io(job, "write initial Host run checkpoint", error)
                })
            {
                bound = ctx.agent.storage().begin_host_run(session, run_id).await;
            }
        }
        if let Err(error) = bound {
            return (false, Err(error));
        }
        session.set_host_run_id(run_id);
        host_bound = true;
        // Publish the child's process-global workspace only after this task owns
        // both the exact runner slot and logical-session router. A rejected
        // cross-entry caller must not overwrite a live owner's tool root or
        // materialize a directory it was never authorized to use.
        if let Some(ref ws) = session.workspace {
            let stored = bamboo_agent_core::workspace_state::set_workspace(
                &session.id,
                std::path::PathBuf::from(ws),
            );
            session.workspace = Some(stored.to_string_lossy().to_string());
        }

        // Persist a running marker only after this task owns both the runner slot
        // and the logical-session router. A distinct cross-entry collision is a
        // synchronous setup failure and must never leave a false durable `running`
        // state behind.
        session.set_last_run_status("running");
        session.clear_last_run_error();
        let retired_pending =
            crate::execution::ChildCompletionSource::retire_pending_delivery_for_successor(
                session, run_id,
            );
        let mut saved = ctx.agent.persistence().save_runtime_session(session).await;
        if let Err(error) = &saved {
            if local_backend
                && !startup_cancel.is_cancelled()
                && startup.is_some_and(|startup| {
                    startup.retry_io(job, "save Child running checkpoint", error)
                })
            {
                saved = ctx.agent.persistence().save_runtime_session(session).await;
            }
        }
        (retired_pending, saved)
    };
    let (retired_pending, running_saved, setup_panicked) = if local_backend {
        use futures::FutureExt;
        match std::panic::AssertUnwindSafe(publish_running)
            .catch_unwind()
            .await
        {
            Ok((retired, saved)) => (retired, saved, false),
            Err(_) => (
                false,
                Err(std::io::Error::other("local Child running setup panicked")),
                true,
            ),
        }
    } else {
        let (retired, saved) = publish_running.await;
        (retired, saved, false)
    };

    match running_saved {
        Ok(()) => Ok(()),
        Err(error) => classify(
            error,
            local_backend,
            setup_panicked,
            host_bound,
            retired_pending,
        ),
    }
}

pub(super) async fn cleanup(
    ctx: &SpawnContext,
    session: &Session,
    run_id: &str,
    setup_panicked: bool,
) -> Result<(), String> {
    use futures::FutureExt;
    if setup_panicked {
        // A dropped Tokio filesystem future may leave blocking work
        // outstanding. Never turn a persistence panic into a no-work
        // stop certificate or release this backend's Actor writer.
        Err("startup persistence panicked; resource stop is unconfirmed".into())
    } else {
        std::panic::AssertUnwindSafe(
            ctx.external_child_runner
                .abandon_child_execution(session, run_id),
        )
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err("local Child startup cleanup panicked".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_binding_and_pending_delivery_gate_snapshot_failures() {
        use StartFailure::*;
        for local in [false, true] {
            for host_bound in [false, true] {
                for retired in [false, true] {
                    for conflict in [false, true] {
                        let error = if conflict {
                            std::io::Error::other(bamboo_domain::SessionAuthorityConflict(
                                "stale".into(),
                            ))
                        } else {
                            std::io::Error::other("unavailable")
                        };
                        let outcome = classify(error, local, false, host_bound, retired);
                        if local {
                            assert!(matches!(
                                outcome,
                                Err(Local {
                                    panicked: false,
                                    ..
                                })
                            ));
                        } else if conflict || !host_bound {
                            assert!(matches!(outcome, Err(Unbound(_))));
                        } else if retired {
                            assert!(matches!(outcome, Err(PendingDelivery(_))));
                        } else {
                            assert!(outcome.is_ok());
                        }
                    }
                }
            }
        }
        assert!(matches!(
            classify(std::io::Error::other("panicked"), true, true, true, false),
            Err(Local { panicked: true, .. })
        ));
    }
}
