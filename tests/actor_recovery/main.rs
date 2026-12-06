//! The real Host recovery cases run together so their independent lease waits can overlap.
#![cfg(unix)]

// Bound each real Host so concurrent fixture cases can share a CI runner.
const HOST_HTTP_WORKERS: &str = "2";

mod child_owner_replacement;
mod ordinary_root_actor_writer;
mod ordinary_root_inbox_lifecycle;
