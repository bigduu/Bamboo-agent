# Task runtime filesystem publication lifetime

Ordinary Task reads and commits take the target Session's cross-process
lock. Task plan replacement, status updates and evaluator CAS patch the
existing runtime sidecar. Commits preserve unrelated runtime fields and
revalidate the Session lifetime and Task revision. A bound tool callback
also verifies its Actor lease before writing and publishing.

## Lock ownership

Legacy paired commits and undo take the profile transaction gate followed by
both Session locks in lexical order. The journal still uses the existing
format. A scoped Task access checks pending journals for its target while
holding that Session's lock. General runtime readers retain the legacy gate.
The version-migration journal remains a profile-wide maintenance barrier.

Copy holds the source and target Session locks during snapshot and
publication. Clear holds its target Session lock. Root deletion holds
the affected subtree's Session locks and Child deletion locks the Child
and any descendant activation it cancels. These operations acquire Session
locks after the existing maintenance guards. Scoped Task operations release
their single Session lock before entering any legacy pair recovery.

Bamboo #1354's ownership contract applies through every started filesystem
replacement. The blocking job retains its acquired guards through temporary
file creation, write, sync, replace, parent directory sync and cleanup. An
owned legacy journal job also retains the pair's guards through publication or
marker changes. Windows uses the replace-existing primitive. This lock
ordering requires concurrent writers sharing a directory to use a build that
supports Session-scoped Task writes.

## Cancellation and recovery

If cancellation occurs during the first paired write, that started write can
finish, but the second async write and journal finalization need not run. The
retained pending journal fences both member Sessions until existing recovery
restores the pair. Cancellation during undo or
recovery can likewise leave recovery incomplete. The completed filesystem job
releases its lock; a later recovery call must finish the existing protocol.

An error before replace leaves the old runtime target in place. An error after
replace may expose the new target even though final durability failed. Neither
case is reported as a successful durability event. Temporary cleanup remains
best effort and preserves the original error. These outcomes are not rolled
into an invented whole-transaction success guarantee.

## Native acceptance fixtures

`v2/task_publication_lifetime_tests.rs` uses synchronous barriers inside the
actual std replacement and error-cleanup path. Test-only hooks are isolated by
Store or exact unique constructor home; there is no production hook registry.

The bounded matrix covers:

- single CAS, paired first/second replacement, first/second undo, explicit and
  constructor recovery;
- caller abort before replace, and actual Tokio `shutdown_background` or
  `shutdown_timeout` while the native job is parked after replace;
- errors before and after replace, plus cancellation and runtime shutdown at an
  actual error-cleanup barrier;
- precreated independent Stores and FileExt probes showing ownership of the
  target Session locks and the legacy transaction gate during their jobs;
- rejection of scoped reads on the affected pair until recovery and continued
  Task reads and writes on an unrelated Session during recovery, copy and
  deletion;
- legitimate subsequent context B publication using the now-current Task
  generation, then actual never-activated Actor claim and reopen verification
  of summary, compression events, model-context state, history and Actor birth.

The fixture releases native barriers during panic cleanup. After runtime
shutdown it uses the precreated Store for lock/recovery observation and a fresh
Store for later publication on the replacement runtime, rather than claiming a
terminated search worker continues to run.

This document describes the implementation and acceptance design. Execution
receipts separately identify the exact tested source, platform, and outcomes;
source inspection alone does not establish native test success.
