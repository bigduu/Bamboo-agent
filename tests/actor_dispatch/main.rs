//! Real local and remote Actor dispatch through the compiled Bamboo binary.
#![cfg(unix)]

// Bound each real Host so concurrent fixture cases can share a CI runner.
const HOST_HTTP_WORKERS: &str = "2";

mod compact_subagent_facade;
mod named_profile_application;
mod remote_broker_activation;
