//! Ledger HTTP endpoints — the `/api/v1/ledger` surface over the
//! prospective-record ledger (todos, events, reminders, habits).
//!
//! Thin REST layer over [`bamboo_memory::ledger_store::LedgerStore`], mirroring
//! the `ledger` agent tool's argument conventions (see
//! `bamboo-server-tools/src/ledger`) so a UI and the agent read/write the same
//! store the same way. Reminder synchronization is shared with the tool.

mod handlers;
mod types;

pub use handlers::{agenda, delete_record, list_records, patch_record, todos, upsert_record};
pub use types::{
    AgendaQuery, ListRecordsQuery, LocateRecordQuery, PatchRecordRequest, UpsertRecordRequest,
};

#[cfg(test)]
mod tests;
