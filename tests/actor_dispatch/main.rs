//! Real local and remote Actor dispatch through the compiled Bamboo binary.
#![cfg(unix)]

// Bound each real Host so concurrent fixture cases can share a CI runner.
const HOST_HTTP_WORKERS: &str = "2";

#[path = "../support/actor_host.rs"]
mod actor_host;
mod compact_subagent_facade;
#[path = "../support/listener_discovery.rs"]
mod listener_discovery;
mod named_profile_application;
mod remote_broker_activation;
