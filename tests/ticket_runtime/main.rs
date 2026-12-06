//! Synthetic Ticket scenarios exercising the same real Host and Worker fixture.
#![cfg(unix)]

#[path = "../support/ticket_runtime.rs"]
mod fixture;

mod context_controls;
mod offline_runtime;
mod runtime_lifecycle;
mod runtime_mvp;
mod supervisor_acceptance;
mod supervisor_resolution;
mod supervisor_tools;
mod user_ingress;
mod worker_questions;
