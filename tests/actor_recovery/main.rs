//! The real Host recovery cases run together so their independent lease waits can overlap.
#![cfg(unix)]

// Bound each real Host so concurrent fixture cases can share a CI runner.
const HOST_HTTP_WORKERS: &str = "2";

#[path = "../support/actor_host.rs"]
mod actor_host;
#[path = "../support/host_readiness.rs"]
mod host_readiness;
#[path = "../support/listener_discovery.rs"]
mod listener_discovery;
#[path = "../support/root_probe_evidence.rs"]
mod root_probe_evidence;

mod child_owner_replacement;
mod host_startup;
mod ordinary_root_actor_writer;
mod ordinary_root_inbox_lifecycle;
