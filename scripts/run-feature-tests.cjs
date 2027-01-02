#!/usr/bin/env node
"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const { createHash } = require("node:crypto");
const { spawnSync } = require("node:child_process");
const { parseCounts } = require("./test-groups.cjs");
const SERIAL_STORAGE_FAMILIES = ["root_birth_tests", "host_root_create::tests", "supervisor_management_tests",
  "supervisor_management_lifetime_tests", "supervisor_proof_tests", "supervisor_management::observer_lock_order_tests",
  "supervisor_management::current_user::observed_history_guard_tests"].map((name) => "v2::" + name + "::");
const SERIAL_STORAGE_FILTERS = ["root_birth_tests", "host_root_create::tests", "supervisor_management", "supervisor_proof"];
const SERIAL_STORAGE_SELECTORS = [...SERIAL_STORAGE_FAMILIES,
  "session_merge::tests::supervisor_management_race_rejects_staged_task_callbacks_and_fresh_invocation_succeeds"];
const ROOT_BIRTH_CASES = ["root_birth_existing_root_progress_and_scope_reads_remain_shared",
  "root_birth_all_entrypoints_wait_for_retained_shared_authority", "root_birth_final_shared_writer_guard_and_missing_title_fail_closed",
  "root_birth_cancel_retains_exclusive_owner_and_pending_proof_stays_closed"];
// Planner library cases have one canonical default compiler and serial owner.
const PLANNER_SERIAL = {
  "bamboo-engine": {
    "target": "bamboo_engine",
    "filter": "planner_artifact",
    "names": [
      "session_app::child_completion_coordinator::tests::planner_artifact_completion_publishes_before_durable_resume_and_deduplicates",
      "session_app::child_completion_coordinator::tests::planner_artifact_real_boot_recovery_keeps_unconfirmed_wait_and_report_private",
      "session_app::child_completion_coordinator::tests::planner_artifact_terminal_sibling_recovery_publishes_the_same_bounded_reference",
      "session_app::child_session::planner_artifact::tests::planner_artifact_binds_source_revision_and_never_grants_execution",
      "session_app::child_session::planner_artifact::tests::planner_artifact_completion_only_publishes_current_sealed_report",
      "session_app::child_session::planner_artifact::tests::planner_artifact_file_is_rebuildable_immutable_and_nofollow",
      "session_app::child_session::planner_artifact::tests::planner_artifact_large_report_metadata_is_not_limited_by_resume_budget",
      "session_app::child_session::planner_artifact::tests::planner_artifact_rejects_unsealed_nonreadonly_unknown_and_duplicate_reports",
      "session_app::child_session::planner_artifact::tests::planner_artifact_synthetic_failure_returns_no_report_or_file_but_unsealed_success_is_rejected"
    ]
  }
};

const DEFAULT_TELEMETRY_CASE = "telemetry::config::tests::explicit_enable_without_transport_feature_fails_without_starting_exporter";
// Audited from accepted dev3fe and the live-bootstrap candidate: preserve the
// existing FileInbox, current-user/Work and TicketApplication ownership. The
// stream checkpoint and Inbox/actor methods are unconditional; the new root
// bootstrap tests are cfg(test) and belong to the default storage catalog.
// Default harnesses own 20 storage, two LLM and four Unix server live cases,
// plus five fresh-input server regressions; none match the serial exclusions.
// Feature cfg expressions, 31 default owners, four contexts and 20 explicit
// additive cases remain unchanged. Default catalogs own retry and Stop tests.
// The test-utils-gated engine semaphore helper is used by the default
// reloadable-provider test in server-other via the server's dev dependency.
// Gold router and reload cases belong to existing server default shards;
// registry proof cases remain in the default bamboo-llm package owner.
// Legacy background, resume summary and per-run isolation are default engine
// tests in packages-3. Host lock coverage is server-execute; Schedule and
// Connect resolver coverage is server-other. Live resume summary controls stay
// in default engine packages-3; direct background admission stays in default
// LLM packages-2, and the reloadable provider proof stays in server-other.
// The injected project Dream endpoint A/B case stays in server-handlers.
// The local trace sampler adds one otel-otlp-only test to the infrastructure
// additive owner; local trace, API, engine and hook tests use default owners.
// The usage-presence normalization and its test are unconditional and remain
// with the default engine owner; additive feature cases are unchanged.
// Session-reference and local-OTLP redaction tests use their existing owners.
// Root-fenced startup/response guard cases remain in the default storage owner;
// Connect and Schedule routing cases stay in server-other, reasoning resolution
// in the default engine owner, and Observer cases in server-app-state.
// Gemini replacement and budget cases remain in the default bamboo-llm and
// bamboo-engine owners (packages-2 and packages-3); Responses cases remain in
// the default server-handlers owner. No additive feature cases changed.
// Model-usage settings validation and dry-run regressions are unconditional
// server-settings cases; the shared event allowlist is unconditional too.
// SubAgent compact creation/pagination regressions belong to server-other,
// facade budget validation to packages-4 and circuit regressions to packages-3.
// Host output-cap and compressor checks also belong to packages-3. The existing
// compression library counts content pages against the dispatch cap; the
// test-utils diagnostic records each read attempt. No additive feature-only
// cases were added. The compact/actor integration targets are default cases.
// Bound Supervisor history adds four ordinary Actix cases to server-handlers.
// Its two storage guard cases belong to the existing serial storage owner;
// they are excluded from the ordinary storage run and executed once serially.
// Two identity-bound clear-readback Actix cases also belong to server-handlers;
// They add no feature-only cfg or new owner. The 20 additive cases are unchanged.
// The C1 pending predicates add two ordinary domain packages-2 cases and three
// server-handlers Actix cases; none is an additive feature-only case.
// Terminal projection/replay tests and hooks are cfg(test), owned by the
// default storage packages-0 library. V2's existing test-utils cfg is unchanged;
// the four additive contexts still own the same 20 feature-only cases.
// Publisher mode/revocation serde and CLI/CAS cases are unconditional config
// library tests in packages-4. Policy HTTP/setup cases remain server-handlers;
// signature and compatibility-merge cases remain server-other. Moving the
// ungated policy definitions out of config.rs changes this source fingerprint,
// but no feature cfg expression, default target or 20 additive cases changes.
// Terminal projection hooks/tests from accepted #2463 remain default
// storage/packages-0 cases; existing V2 test-utils cfg is unchanged.
// #2452 adds unconditional policy control in TicketApplication, fingerprinted
// by its existing ticket-runtime-fixtures cfg. Six Ready owner cases belong
// to server-tests-1 and Worker-auth to server-handlers. All four additive
// contexts and 20 explicit cases remain unchanged.
// Admitted #2469 runtime observation and #2460 terminal-save integration keep
// their existing default owners; no additive context or case selection changes.
// #2453 adds an unconditional token-budget owner module to TicketApplication,
// whose existing ticket-runtime-fixtures cfg fingerprints its complete source.
// Five canonical configuration cases join default bamboo-tickets/packages-0;
// four native HTTP cases join native_work_token_budget/server-tests-0; the
// Worker-auth case belongs to server-handlers. No feature cfg, package graph,
// additive context or its 20 explicit cases changed.
// Both owner entrances now share the actual HTTP acceptance path. Their
// original default owners remain distinct, with no additive case repetition.
// #2503's unconditional evidence exports change the fingerprinted facade only.
// Host cases stay in server-app-state; Core/Projects stay in packages-3.
// Existing four additive contexts and twenty selected cases are unchanged.
// #2510 changes config.rs inside its existing test-utils-sensitive closure.
// Shared compression policy/serde regressions are ordinary config/packages-4
// cases; domain/packages-2, compression/packages-0, engine/packages-3 and
// skills/packages-1 retain their default owners. Feature declarations, cfg
// expressions, module edges, four additive contexts and twenty selected cases
// are unchanged.
// #2522 keeps patrol prompt and tokenizer tests in their existing default
// owners. The Model Policy projection and Host evidence fixture use the
// config and server-app-state owners. All additive cases are unchanged.
// Its patrol bounds regression extends the existing config/packages-4 case.
// #2527 adds an ordinary workspace receipt case to packages-0 and a native
// progress case to the existing Ready integration owner in server-tests-1.
// The receipt implementation changes the fingerprinted file source while the
// four additive contexts and twenty selected cases remain the same.
// #2534 adds patrol endpoint configuration and the Ready Host adapter.
// The existing config and server-app-state owners cover those regressions.
// #2547 extends the same Model Policy and server-app-state test owners.
// #2513 changes the final-request checkpoint reprepare path in engine
// stream_execution/image_fallback so a bookkeeping-only checkpoint no longer
// repeats the paid Legacy Vision description. Its regression cases are ordinary
// default bamboo-engine library tests in packages-3; stream_execution/tests.rs
// carries no feature cfg expression and is not feature-sensitive at all. Only
// stream_execution.rs is fingerprinted, through its pre-existing
// `cfg!(feature = "token-usage-log")` observation line, and its whole-file
// source hash moves with the new helper. No feature declaration, cfg
// expression, required-features target, owner, additive context or explicit
// case changes; engine tests are not part of any additive feature owner.
// Role-scoped tool loading and the provider wire regressions run in the
// existing default Engine and LLM owners. No feature context changes.
// #2583 adds compact model catalog and canonical Child selection observations
// to the existing default Engine, Server Tools and Server owners. No feature
// declaration, additive context or explicitly selected case changes.
// #2582 changes the complete V2 writer source covered by its existing
// test-utils fingerprint. Presentation-metadata regressions remain ordinary
// storage/packages-0 and metadata-service/server-other cases. No feature
// declaration, module gate, additive context or selected additive case changes;
// the existing four contexts still own the same twenty feature-only cases.
// #2598 preserves all four additive contexts and twenty feature-only cases.
// Scoped path controls and default-shaped Host file regressions remain with
// the existing default Tickets/Engine owners; no new test producer.
// #2599 keeps paged-file codec, scoped I/O and Native Read/Task cases in
// the existing default Tickets/Engine/Agent owners. Additive contexts and
// their twenty explicit cases are unchanged; no second test producer.
// #2603 keeps Work-update union/authority cases in default Server tools.
// The direct jsonschema dev edge reuses the locked existing validator; no
// feature declaration, additive context or twenty-case selection changes.
// #2604 exposes the existing native wait through the compact facade. Its
// normalization/Host/permission regressions retain the default package owners;
// all four additive contexts and their twenty explicit cases are unchanged.
// #2608 keeps removal-scope native fork/barrier regressions in the existing
// default server-browser owner; all additive contexts and cases are unchanged.
// #2611 keeps Local Read retry-window and strict Remote whole-read cases in
// default Engine, plus the >64-page native fixture in its default Agent owner.
// No feature declaration, additive context or twenty-case selection changes.
// #2657 uses packages-0 for Storage and server-app-state for parallel dispatch.
// The dispatch fixture uses Storage's existing test-utils dev dependency.
// #2664 runs Human and delegated approval regressions in server-handlers and
// server-app-state using Storage's existing test-utils dev dependency.
// #1125 keeps provider deletion recovery in packages-4 and the HTTP cases in
// server-settings. The existing additive contexts and cases are unchanged.
// #2741 keeps the tool advisory and request regressions in the default Engine
// owner. Stream lowering changes without adding a feature or test context.
// Copilot retirement removes its default provider and OAuth cases. The
// replacement checks run in the existing config, LLM, server-settings and
// server-app-state owners. The four additive contexts and 20 cases stay intact.
// #2742 keeps output-limit coverage with the existing default Engine and LLM
// owners. The request changes move the fingerprint without changing ownership.
// #2757 reasoning repetition and optional recovery budgets are default Engine
// cases in packages-3. Provider stream cases belong to default LLM packages-2.
// The four additive contexts own their 20 explicitly selected cases.
// #2772 model metadata and request window regressions use the default LLM
// packages-2 and Engine packages-3 owners.
// #2790 scopes the default Chat Completions tool projection in the engine.
// Its regression stays in the default Engine owner with the same additive cases.
// #2802 changes unconditional disabled-tool alias resolution in Config.
// Its regression stays in default packages-4. Feature cfg, four additive
// contexts and twenty feature-only cases retain their existing owners.
// #2807 changes guidance assembly in the feature-sensitive stream runner.
// Guide/cache cases stay in default Engine/packages-3. The token-usage-log
// cfg, four additive contexts and twenty feature-only cases are unchanged.
// #2850 retires the separate consent check in the default Storage save path.
// Supervisor inheritance cases use the existing Server test owners.
// #2447 keeps session activity API cases in server-handlers and runtime-only
// wait projection and index rebuild cases in the default Storage packages-0
// owner. No feature declarations or additive catalog entries changed.
// #2868 binds deferred Runtime startup to its exact Inbox generation.
// The real Actor regressions use default Engine packages-3. Storage and
// Domain remain on their existing owners. The additive catalog is unchanged.
// #2867 keeps reserved expiry receipts private through staging and startup.
// Its expiry, interruption and rejection coverage belongs to the default
// Engine packages-3 owner. Storage's feature-sensitive closure changes,
// while its default owner and the additive cases stay unchanged.
// #2851 keeps paced Loop host/HTTP tests in default server-app-state and
// server-handlers. The #2875 Runtime append and wait regressions belong
// to the existing Engine packages-3 owner.
// #2872 runs optional catalog pressure in default SkillStore packages-1 and
// the Native HTTP regression in server-other. The latter enables the scoped
// test helper through its dev-dependency. The additive catalog stays at 20.
// #2871 keeps Workflow authoring pressure in server-settings and retains
// the existing SkillStore ownership and additive test catalog.
// File-change receipt projection edits the stream runner covered by its
// token-usage-log cfg. Receipt and wait regressions use the default Engine
// and Compression owners. The four additive contexts and 20 cases stay intact.
// #2882 changes live external-memory projection and legacy context fitting.
// Its wire ordering and preparation regressions stay in the existing Engine owner.
// #2909 changes the stream runner and Anthropic renderer. Their cache cases
// use the default Engine packages-3 and LLM packages-2 owners.
// #2916 retains the default Server library, native Work and Ready Work owners
// for Chat and Work settings. The four additive contexts and 20 cases stay intact.
// #2922 changes the existing feature-sensitive SubAgent adapter. Exec wait
// cases use the default Agent, Engine and Server owners; nested creation stays
// in default server-other. The additive contexts and case names are unchanged.
// Session archive regressions use default Storage and server-handlers.
// The capacity-bound HFS+ acceptance is explicitly selected on macOS.
// #2929 changes the feature-sensitive prompt runner. The clock checks remain
// in the default headless cases and the prompt and Skill tests retain their
// existing owners. The four additive contexts and 20 cases stay intact.
// #2935 keeps Supervisor route, prompt refresh and handoff cases in the default
// Engine and Orchestration owners. Additive feature selections stay the same.
// #2936 retains the existing Engine, Server, and Skill test owners.
// Ordinary Ultra shell admission and Child guidance use the existing Engine,
// SDK, Server, and CLI test owners. The additive contexts stay the same.
// Shell wait guidance uses the existing Engine continuation and prompt tests.
// #2939 adds the vendored LiteLLM default suite and three schema tests to packages-1.
// Codex Work handoff uses the default server-app-state and server-tests-0
// owners. Continuation formatting stays in the Orchestration packages-3 owner.
// #2940 enables the Messages comparison in the existing bamboo-llm default owner.
// #2943 adds OpenAI wire comparisons to the same default bamboo-llm owner.
// #2942 adds the Gemini adapter and signed replay in the existing LLM and Engine owners.
// Managed Root and legacy Work Ultra cases use the existing native Work test
// target. Ultra model ceilings retain their existing default Engine owner.
// Messages cache checkpoints and SSE usage stay in the existing LLM,
// Engine, and Server handler owners.
// Summary requests retain the default Compression, Engine, Agent Core, and LLM
// owners. The session_compaction target stays in server-tests-0.
// #2475 retains the CLI cleanup and Ticket fixtures in their existing owners.
// The ticket-runtime-fixtures context selects the same additive cases.
// Session history cache and paging cases belong to the default Storage and Server library targets.
// #2995 keeps the ordinary Side Chat Actix fixture in server-handlers.
// Main-owned clear metadata changes the sensitive Storage closure. Additive cases stay unchanged.
// #3003 keeps Gemini frame decoding and fallback cases in the default
// bamboo-llm packages-2 owner. The litellm-wire-types replay guard uses the
// existing feature, and the additive contexts retain their case selections.
// #3005 uses the default Grep packages-2, Engine packages-3, and infrastructure
// packages-4 owners. The new span attribution test is shared across telemetry
// configurations, and the additive catalog retains its existing selection.
// #3012 adds default Config, Engine and Server settings tests to their existing owners.
// The additive contexts and their case selections are unchanged.
// #3018 keeps the session header rendering and provider request regressions in
// the default bamboo-llm packages-2 owner. Additive contexts stay unchanged.
// #3009 keeps Work handoff guidance in the default Engine owner. The existing
// ticket_supervisor_tools integration target remains in agent-tests-1.
// #3040 places Ticket update readiness cases in the default server-app-state
// owner. Existing feature-gated Ticket fixtures retain their additive owners.
// #3027 keeps desktop recovery in the default Server, Storage and native
// Root integration owners. The additive case selections are unchanged.
// Scoped prompt recall retains the ordinary Engine, Memory, and Config cases.
// Supervisor discovery recovery and its wire regressions use the default Engine owner.
// #3068 keeps on-demand memory regressions with Engine/packages-3,
// Config and Server Tools/packages-4, and server-app-state. Transient Session
// metadata remains with Storage/packages-0. The Stream, Config and Storage
// source records change while all five contexts and 23 additive cases retain
// their existing owners.
// Shell wait projection and text-only round-cap summaries retain the default
// Engine and LLM test owners. Their feature-sensitive source records change
// with the same additive contexts and case selections.
// Post-reap Work diagnostics retain the default Ticket harness owner and its
// existing feature-gated recovery case remains the sole additive selection for that harness.
// Running Session coordination extends the default Engine, Storage, Permission
// and server-app-state owners. Its live Host case stays in the ordinary Root
// Inbox lifecycle target. The existing five contexts and 23 additive cases
// retain their current owners.
// #3088 keeps provider-stream and planned-update regressions in the default
// Engine and Server owners. The provider execution source records change;
// all five additive contexts and 23 case selections retain their owners.
// #3126 registers a private Windows test module in Ticket's feature-sensitive
// store source. Its one ignored case belongs to the exact-source Windows
// standard-user probe. Default package owners and 23 additive cases stay intact.
// #3134 updates the feature-sensitive Config source. Ledger regressions stay
// with the default Config and Server Tools owners in packages-4 and Engine in
// packages-3. The five additive contexts and 23 cases retain their owners.
// #2423 anchors the legacy ACK in existing feature-sensitive Inbox modules.
// Its ordinary receipt regressions belong to the default storage packages-0 owner.
// #727 updates the feature-sensitive Session index source. The new Project list
// HTTP case belongs to server-handlers; additive contexts and selectors stay intact.
// #3163 extends the Grep trace fields. Worker, projection and HTTP checks
// stay with their existing default Tools, Infrastructure and Server owners.
// #3169 keeps message-fork tests in default Storage/packages-0 and server-handlers.
// The five additive contexts and 23 case selections retain their current owners.
// #3189 adds default Server HTTP and Storage Root writer regression cases.
// Request-budget and self-history checks retain the existing Engine and Storage owners.
// #3266 adds Project Manager routing to the existing Server Ticket owner.
// Restart, Section placement, and submission use native_work_acceptance in
// server-tests-1. Cargo features and additive case selections stay the same.
// #3268 updates the Ticket command source. Draft context uses the default
// project_board integration target in packages-0. Additive selections stay intact.
// The Ticket Creator changes the existing Server Tools and Engine sources.
// Its native Project admission case uses native_work_acceptance in
// server-tests-1. Additive selections stay intact.
// Project scan uses native_work_acceptance in server-tests-1. Required-file
// checks stay with default Tickets in packages-0, and summary parsing stays
// with the default Orchestration owner. Additive case selections stay intact.
// Skill quality uses the default Skills package and the existing list case in
// server-handlers.
// Tool-output previews use the default Engine (packages-3), Config and
// Server Tools (packages-4), Domain (packages-2), and Compression and Storage
// (packages-0) owners. The original-output regression uses session_history_read.
// The existing five additive contexts and 23 cases retain their owners.
// #957 covers missing-wait recovery in the default Engine owner (packages-3)
// and cross-store Stop in the default Storage owner (packages-0).
// #3309 registers session list migration and corruption recovery with the
// existing default Storage and Server owners. Additive selections stay intact.
// #3323 keeps model output limits with the default Engine, LLM and Server
// owners. The five additive contexts retain all 23 cases.
// #3333 places the settled-history wake and post-finalization crash cases in
// the default server-app-state shard. Recovery candidate storage stays in
// packages-0. The five additive contexts and 23 cases retain their owners.
// #1871 uses the default Config (packages-4) and server-app-state owners.
// Feature declarations and additive selections stay unchanged.
// #1870 stays in the default agent-core (CLI) and packages-4 (Config) owners.
// #3349 keeps cross-store child counts in default Storage packages-0 and
// Session detail HTTP coverage in server-handlers. Additive cases stay unchanged.
// #1332 keeps first-chat admission in server-chat and real Host process
// coverage in ordinary_root_owned_inbox_restart (server-tests-1). The Inbox
// receipt observer and all new cases are available in the default configuration.
// #3371 exercises background exec wait ownership and checkpoint recovery in
// default Engine (packages-3).
// The affected Domain and Storage code retain their default owners and feature cases.
// #1797 uses the default Engine (packages-3) and server-app-state owners.
// The terminal-source test helper is available through the Server dev dependency.
// #3373 keeps its Project Manager Host regression in native_work_acceptance
// and the scoped transcript reader in the existing default Storage owner.
// #3377 keeps catalog range and current-user scope cases in Storage (packages-0).
// The managed-sessions Host case stays in server-handlers.
// #3379 uses the existing default Engine round lifecycle owner (packages-3).
// #3383 keeps round preparation and summary-deadline regressions in the same
// default Engine owner. The stream source changed without adding an additive case.
// #3389 adds session status and history concurrency regressions to the default
// Storage owner (packages-0). The five additive contexts and 23 cases are unchanged.
// #2678 records the managed Workspace binding in the default Storage owner.
// Its parser uses packages-3 and the normal registered tool uses server-app-state.
// #2673 keeps the managed handoff and scoped reply regressions in their default
// Orchestration, Engine (packages-3) and Server (server-app-state) owners.
// #3420 keeps the native admission and config tests in default Engine (packages-3)
// and Config (packages-4). The additive case ownership is unchanged.
// #3422 uses default Skills (packages-1) for persisted draft listing and
// server-handlers for the registered management route.
// #3424 keeps the tool and Inbox regressions in the default Server
// server-other owner. The Engine delivery path uses packages-3.
// #3426 keeps the idle Child publication checks in the default Server
// server-other owner. The tool-dispatch scope and Storage changes use the
// existing default package builds and additive case owners.
// #3428 keeps the transcript sampling cases in default Storage (packages-0).
// The registered metrics route stays in the default Server server-other owner.
// #3430 extends a default Engine (packages-3) test to verify the usage
// journal under its existing debug or explicit token-usage-log gate.
// #3432 uses the default Engine wire (packages-3) and OpenAI provider
// regressions (bamboo-llm/packages-2), with unchanged feature selections.
// #3439 retains generated preview cases in default Skills packages-1 and
// registered Skill preview coverage in server-handlers. Additive cases are unchanged.
// #3455 extends the existing native_work_acceptance target for an ordinary
// Root becoming Work's execution Session. Feature ownership is unchanged.
// #3451 covers the live model route in default server-execute and stale writes in
// default Storage and Engine. The additive feature cases keep their existing owners.
// #3441 runs the automatic MessageSummary route and request-context regressions
// in the default Engine owner (packages-3).
// #3479 exercises history replay and response conversion in the default bamboo-llm packages-2 owner.
// #3484 covers native Work result recovery in server-app-state, the actual
// Ultra request in server-tests-1, and the shared dispatch identity in packages-3.
// #3485 covers cold native Ticket reconciliation and its advisory diagnostics in server-app-state.
// #3496 keeps Child wait policy merging in default Storage (packages-0) and
// the registered delivery and completion regressions in server-other.
// #3499 exercises missing, readable and replaced Session Main paths in default Storage (packages-0).
// #3498 exercises cancellable cold inventory and activation resources in default Skills (packages-1).
// #3502 exercises workspace catalog edits after native watcher startup in default Skills (packages-1).
// #3495 exercises search admission, skill refresh and session persistence in
// their default owners. Windows OCR keeps its existing native coverage.
// #3508 verifies Host callback retirement in server-app-state and live activation in packages-3.
// #3505 keeps native shell dispatch in the default engine/tools targets and verifies Seatbelt on macOS.
// #3511 exercises Project worktree selection and Work replay in server-tests-1.
// Worktree inventory and patrol evidence use server-handlers and packages-3.
// #3521 covers the persisted Root claim in packages-0 and its HTTP Execute in server-execute.
// #3540 keeps native Schedule tests in server-other and checkpoint tests in packages-0.
// #3544 stages the invalid mode Workflow edit in the default Skills packages-1 test.
// #1331 exercises the default Storage journal and the server-other Child
// steering recovery cases. Existing additive feature owners remain unchanged.
// #3551 exercises guarded Root chat publication in Storage/packages-0 and server-chat.
// #1333 exercises Root chat execution in the same Storage/packages-0 and server-chat owners.
// #3556 verifies Work outputs in Tickets and Orchestration and the existing agent-tests-0 Host cases.
// #981 covers transcript retention in Domain/packages-2 and Storage/packages-0.
// The cancellation fixture remains in the default Engine/packages-3 suite.
// #1272 covers Root Child quotas in Storage/packages-0, Engine/packages-3,
// and the existing remote broker fixture in agent-tests-2.
// #3561 exercises nested idle Child publication in server-other and Root
// quota and retry behavior in Storage/packages-0.
// #3565 exercises resident draft publication and replay in server-other.
// Root birth admission retains its own default Storage packages-0 coverage.
// #3567 covers forwarded idle Child replay and cancellation in server-other,
// the Host dispatch in packages-3, and the remote Worker in agent-tests-2.
// #3575 covers registered idle resident reassignment, recovery and stale
// writers in server-other. The default Storage and Engine owners are unchanged.
// #3582 verifies Root mode compatibility in default Storage and ordinary Ultra
// tool and Skill eligibility in the existing Core, Engine, SDK, Server and CLI suites.
// Retiring backlinks updates the fingerprint of the same feature-sensitive Rust files.
// #3569 exercises native Child timeouts, passive stop notices and sibling
// completion replay in the existing bamboo-engine packages-3 owner.
// #3570 keeps terminal projection tests in default Storage (packages-0)
// and wake reconciliation tests in server-app-state. The feature contexts stay intact.
// #2420 adds the retained legacy Inbox promotion retry case to default Storage
// (packages-0). The feature contexts and additive selections are unchanged.
// #1066 keeps Skill Store in packages-1, the sticky replay case in packages-3,
// and the real runner case in default Server Tools packages-4.
// #3617 assigns the local discussion HTTP and Inbox delivery test to default
// Server server-other. The Domain and Storage wake changes use the existing
// default packages. The additive features and case selections stay intact.
// #1569 gives the resolver tests to default Config in packages-4, with the
// existing Permission owner in packages-0 and encryption integration in agent-tests-1.
// #1570 exercises legacy key-source failures in default Config packages-4
// and default Server server-other. Feature contexts stay unchanged.
// #3628 exercises session prefix-cache measurement in default Engine (packages-3)
// and persistence in default Infrastructure (packages-4). Additive cases are unchanged.
// #3637 exercises the native Child round-trip and cold Local Chat recovery in
// server-other. Journal cases use default Storage (packages-0), whose existing
// V2 cleanup coverage also protects the Actor lineage. Additive cases are unchanged.
// Ticket fixtures use the local full-suite runner scratch directory.
// Agent shard zero owns the default and additive Ticket fixture selections.
// #3702 updates context pressure in the default Engine and Storage owners.
// #3594 adds selected-run Chat completion delivery and usage coverage in the
// existing default Server and Engine owners.
// #3737 covers Project Dream in default Config/packages-4, Engine/packages-3,
// and Storage/packages-0.
// #3755 adds native Tasks interoperability to default MCP (packages-2).
// Config fixtures take the new field's empty default. Additive cases stay unchanged.
// #3576 covers Native Root MCP handoff in server-other, checkpoint cancellation
// and retry in Engine (packages-3), and Inbox admission in Storage (packages-0).
// #3759 runs compact Child follow-up and replay in the existing default
// agent actor-dispatch and server-tools owners. Additive cases are unchanged.
// #3766 exercises discussion text mention parsing, owned Inbox delivery and
// guest roster permissions in the existing default Server server-other owner.
// #3768 runs source pressure and watcher recovery in the default Skills
// packages-1 owner. Its existing test-utils gate and additive cases are unchanged.
// #3770 waits for mode watcher readiness in the default Skills ledger test.
// #3775 covers the native lease case in agent-tests-0 and dispatch retry in agent-tests-3.
// #3797 retains the default Tickets owner and adds slot refill coverage to
// native_work_acceptance in server-tests-1. Additive case selections stay intact.
// #3805 covers Native Child usage in default Storage (packages-0), Engine
// (packages-3), and the local Actor harness (agent-tests-1).
// #3803 keeps explicit OpenAI wire and Config Share assertions in the default
// bamboo-llm and bamboo-config library owners, and settings in server-settings.
// The transport pin is not feature-gated; additive case selections stay unchanged.
// Provider create receipt regressions run in server-settings.
// #3814's managed Magpie transport regressions use the default LLM library
// owner; no feature-dependent cases or shard ownership changes.
// #3812 retains linked Library admission, watcher and legacy write-authority
// regressions in default Skills (packages-1), and the registered local endpoint
// in default server-other. The feature contexts and additive cases do not change.
// #3804 tests current guidance in the default Engine owner and exact Responses
// input in actor_recovery's session-permissions group. Additive cases are unchanged.
// #3798 keeps native Project Manager worker/old-prompt acceptance in server-tests-1
// and canonical creation/Inbox retry in server-app-state. The Engine guidance
// is not feature-gated; all additive target selections are unchanged.
// #3884 keeps the rejection-before-dispatch outcome, the Project Manager tool
// contract and the Manager prompt suppression in their existing default owners
// (Engine tool_execution/prompt_envelope, domain tool_authority, and
// server-tools/server). No feature-gated target gained or lost a case, and the
// four feature contexts and 20 additive cases are unchanged.
// #3895 shares the existing debug/token-usage-log condition between Engine's
// writer and the metrics response. Both remain covered by their default suites.
// #3918 covers Astra routing and effort in default bamboo-llm (packages-2)
// and the CLI tool round trip in headless_cli_config (agent-tests-1).
// The existing feature contexts and additive cases are unchanged.
// #3899 keeps cancellation coverage in server-tools, server-settings
// (tools::sub_agent_tests) and Engine. The test-utils gates on diagnostics
// and completion source fixtures and the additive contexts are unchanged.
// #3954 changes the Storage Inbox, v2 peer delivery and TicketService scope
// reads. They retain their test-utils conditions. Default Storage, Engine,
// Server and native_work_acceptance cover the new cases. Additive ownership
// is unchanged.
// #3959-3961 keep the existing ticket-runtime-fixtures and test-utils gates
// in ticket_application, child_completion and sub_agent. Matching and supervision are
// ordinary library cases. Host coverage stays in Server and native_work_acceptance.
// No feature-only cases or additive owners changed.
// #3963-3965 change the SubAgent and TicketService sources. Their test-utils
// gates stay in place. Default Engine, Orchestration, Server, Tools and
// native_work_acceptance own the new cases. Additive ownership is unchanged.
// #3984 adds proposal validation and a default workspace_files regression.
// Existing test-utils gates, recovery cases and additive owners are unchanged.
// #3996-4002 retain the ticket-runtime-fixtures and test-utils gates in
// TicketApplication and TicketService. Default Engine and Orchestration
// (packages-3) and native_work_acceptance (server-tests-1) own the added
// regressions. No feature-only cases or additive owners changed.
// #4009-4013 change TicketApplication and Storage Inbox and wait sources.
// No feature gates change. Domain, Engine, Orchestration, ready_work and
// native_work_acceptance own the default cases. Additive owners are unchanged.
// #4038-4044 add a Session index hint and a Ticket submission query in
// v2, session_list_index and service. The test-utils gates are unchanged.
// Default Engine, Orchestration, Server, Server Tools and service_contract
// cover delivery. Existing feature-specific cases retain their owners.
// #4067 adds npm plugin install sources (plugin_source/npm.rs) and npm package
// root discovery in skills; no feature gates or additive owners change.
// #4083 shares the Inbox lease deadline wait between test-utils and the
// default Storage regression. Server still owns claim and ACK expiry tests.
// #4016-4021 keep summary reuse, recovery and review tests with the default
// Engine, LLM, Storage and session_compaction owners. The synthetic Magpie
// tests remain opt-in. No feature gates or additive owners change.
// Editable settings, file reconciliation and credential tests run with the
// default Config and Server suites. Feature gates and additive cases are unchanged.
// The ticket-runtime-fixtures restart helper now reads the MCP snapshot
// from ConfigFacade. The ticket_runtime_files additive case retains its owner.
// #4021 exports the history-window resolver from runner.rs independently of
// test-utils. Receipt and long-history coverage keep the same default owners.
// The Engine forwarder binds provider retry observations in every build.
// Its test-utils gates and additive test ownership are unchanged.
// Official npm mirror prefixes change the default config source. The same
// default packages and four additive contexts own all feature cases.
// #3892 redacts local and forwarded SubAgent read failures.
// The test-utils diagnostics gates and additive test owners are unchanged.
// #4171–4173 keep headless and ACP tests in agent-core and Chat streaming
// in default bamboo-llm. No litellm-wire-types gates or additive cases change.
// #4184 keeps exact-history coverage in default Compression (packages-0),
// Engine (packages-3), Config and Server Tools (packages-4), and
// session_compaction (server-tests-0). No additive feature cases change.
// #3976 keeps the SubAgent test-utils gates unchanged. Default Engine, Server
// and Server Tools cover Child limits alongside native_work_acceptance and
// actor_dispatch. No additive cases change owners.
// #4194 keeps the optional local encoder and ranking tests in default
// Compression via test dependencies. Engine and Server enable local-minilm.
// No additive-only test or existing owner changes.
// #4197 shares the MiniLM directory and pack verification with Server.
// No change to features or test owners.
// #4201 shares listener discovery with the Ticket fixture. The restart
// collision test runs in default ticket_runtime. Additive owners are unchanged.
// #4208 adds a test-utils refresh guard for the default server-handlers case.
// No new test owner or additive feature context.
// #4211 adds the 408 control to the Ticket publication fixture.
// The same four feature contexts now cover 21 additive tests.
// #4220 covers Messages limits in default bamboo-llm (packages-2) and tool
// follow-ups and final evidence in bamboo-engine (packages-3). Additive cases are unchanged.
// #4225 keeps opening SSE retry tests in the default bamboo-llm (packages-2)
// and bamboo-engine (packages-3) owners. No feature gates changed.
// #4256 adds the command scope failure control to Ticket publication.
// Root heartbeat recovery cases run in the existing Engine library owner.
// Default Storage proofs and the additive feature selections are unchanged.
// #4267 keeps the local-minilm recovery and Config test-utils gates intact.
// Default Compression, Config, Engine, Storage and Server tests cover retained
// summaries and retrieval defaults. Additive case selections are unchanged.
// State-first uses the ordinary Config and Engine suites and the existing
// session_compaction HTTP target. It adds no feature-gated test cases.
// Connect deprecation uses the default Config and Server suites. The existing
// test-utils gates in config.rs and additive test selections are unchanged.
// #4291 shares the publication scope probe with default ticket_runtime.
// The restart control is a default test. Additive selections are unchanged.
// #4243 covers output limits in the default LLM, Engine and Server suites.
// The litellm-wire-types gates and additive case selections are unchanged.
// #4304 and #4305 cover Unix catalog refresh in the default bamboo-skills
// suite. The additive and native source/read case selections are unchanged.
// #4322 adds an evaluation launcher diagnostic in process_utils. Existing
// test-utils gates, public helper cases and additive selections are unchanged.
// Command isolation tests belong to the default Tools suite on Linux.
// #4169 keeps the Root runtime test-utils hook unchanged. The new proof
// regressions run in default bamboo-storage. The benchmark is opt-in.
// #4169 JSONL publication, recovery and proof tests run in default storage.
// Existing server tests access the logical Main through storage test-utils.
// The large write volume measurement is opt-in.
// Ticket CLI reads the bounded snapshot in production. Its offline import
// regression stays in the default ticket_runtime test target.
// #4326 extends the default Engine journal test under the existing log gate.
// Offline frame replay remains in the dev-only analytics suite.
// #4400 re-exports a Host adapter from runner.rs. Its existing test-utils
// gate and feature test selection are unchanged.
// #4442 adds OpenAI cache observations to the default bamboo-llm suite
// (packages-2). The LiteLLM feature gates and selections are unchanged.
// #4444 covers pinned Responses rejection guidance in bamboo-llm
// (packages-2). The LiteLLM feature gates and selections are unchanged.
// #4446 shares the deferred search snapshot in bamboo-storage. The default
// suite covers queue isolation and test-utils gates are unchanged.
// #4452 covers final OpenAI output limits in default bamboo-llm tests
// (packages-2). No LiteLLM gates or test selections changed.
// #4454 covers Gemini and Messages limits in default bamboo-llm tests
// (packages-2). No LiteLLM gates or test selections changed.
// #4456 checks saved output caps in the default Storage and Server suites.
// No test-utils gate or feature selection changed.
// #4466 covers Magpie session headers in default bamboo-llm (packages-2).
// The LiteLLM gates and additive test selections are unchanged.
// #4505 exercises Nova npm migration in default config, plugin and server
// tests. Feature gates and additive test selections remain unchanged.
// #4511 covers stream retries in the default LLM and Engine suites and
// capture and acceptance in Agent and Tools. Feature gates are unchanged.
// #4517 covers owner decisions in server-handlers, retry admission in
// server-chat and the final Inbox guard in packages-0 (bamboo-storage).
// Feature gates and additive selections are unchanged.
// #4526 keeps V2 history rollback and publication tests with bamboo-storage.
// Tool classification and execution stay with their existing default owners.
// #4526 checkpoint recovery and CLI trace flushing use default Storage and
// Agent tests. No feature gates or additive selections changed.
// #4526 and #4544-4546 extend default Storage, Engine and Compression tests.
// No changes to feature selection.
// #4547 adds default storage coverage for guarded empty Root input.
// #4558 shares Ticket receipt validation between writes and owner reads.
// Default service_contract and HTTP suites cover it. The test-utils
// publication gates and additive test selections are unchanged.
// #4609 shares listener parsing with the Ticket fixtures. The new Broker
// and Host tests run in default actor_dispatch. Additive cases are unchanged.
// #4632 changes the default strategy in Config and its existing coverage.
// Feature gates and additive cases are unchanged.
// Storage startup now separates recovery and index loading. The test-utils
// attributes and their test ownership in v2.rs are unchanged.

// The notify 9 stale unwatch regression runs in default bamboo-storage (packages-0).
// #4659 shares Start projection with preflight in bamboo-tickets. Default
// admission_validation covers preview. Publication feature gates and
// additive test ownership are unchanged.
// #4665 retires exec waits in SubAgent. Engine test-utils seeds legacy checkpoints.
// Default Tools, Engine, Server Tools and Server suites cover command polling.
// #4495 keeps Actor snapshot and Task publication regressions in default
// Storage (packages-0), and HTTP / tree subscriptions in server-handlers.
// No feature gate or additive case selection changes.
// #4647 registers a V2 module, with board tests under the default Storage,
// Permission and Server owners. Feature gates and additive cases are unchanged.
// #4655 runs in default Ticket service_contract and accept_stop_guard. Publication test-utils cases are unchanged.
// #4657 shares workspace overlap checks with default ready_work and native_work_acceptance. No additive feature change.
// #4660 reuses the Ticket service dependency fence. Default patrol_restart covers verification. The test-utils gates are unchanged.
// #4649 adds Root admission cases under the default Config, Storage and Engine
// owners. Existing feature gates and additive case ownership remain unchanged.
// #3817 changes provider masking on ordinary request paths. Existing
// litellm-wire-types gates and additive test ownership are unchanged.
// #4684 updates native Root queue tests under the default Config and Engine
// owners. Existing feature gates and additive case ownership remain unchanged.
// #3817 adds request-local restoration and counts in default LLM, Engine and
// Server tests. #4691 covers removed tools under the default LLM owner.
// No change to the feature gates or additive cases.
// #4696 packs compact Child message previews under existing budgets.
// The default Engine and Server tests cover the existing test-utils gates.
// #4708 covers paced Loop guidance in server-app-state and owned claims in
// packages-0 (Storage). Feature gates and additive cases are unchanged.
// #4640 borrows skill candidates in the existing default Skills owner.
// Feature expressions and additive cases are unchanged.
// #4718 exposes client search policy on the existing OpenAI provider.
// The default LLM and Engine tests retain ownership. Feature gates are unchanged.
// #3914 changes compact chat routing in packages-4. The test-utils gates
// stay unchanged. server-settings checks target privacy and server-app-state
// checks live Child corrections. No additive cases change.
// #4724 covers compact terminal waits in the default Engine and Server Tools
// suites. The SubAgent test-utils gates and additive cases are unchanged.
// #4741 covers lesson corrections under existing default Engine, Tools,
// Memory and Server tests. Feature gates and additive contexts are unchanged.
// #4744 changes v2.rs under its existing test-utils fingerprint. The new
// case belongs to default storage, native observation tests to default tools
// and engine. No feature-only cases or additive shard changes.
// #4742 keeps lesson exposure and wire regressions in default Engine
// (packages-3), LLM (packages-2) and Memory (packages-0). Metrics stays
// in packages-0. No feature gates or additive cases change.
// #3800 checks directed mentions in the owned Inbox. The Storage feature
// gates and additive cases are unchanged. Storage and Server cover the
// ordered prefix and the held-provider boundary in default tests.
// #4745 keeps retrieval and prompt-cache coverage in default Compression
// (packages-0). The local-minilm gate and additive cases are unchanged.
// #4768 keeps team observation and request draft tests under the default
// Engine owner. No feature expressions or additive cases change.
// #4788 keeps search and Task retry coverage in default Storage (packages-0).
// The test-utils gates and additive cases are unchanged.
// #4829 keeps repair tests in Storage (packages-0) and Engine (packages-3).
// Native Go cases require --include-ignored. All 22 additive cases are unchanged.
// #4837 adds the SubAgent prompt budget test to default bamboo-server-tools
// (packages-4). Existing test-utils gates and additive cases are unchanged.
// #4894 tightens the existing default Server Tools schema budget.
// The test-utils gates and additive cases are unchanged.
// #4955 keeps Child catalog projection in default Server Tools and its
// regressions in Server. The test-utils gates and additive cases are unchanged.
// #4966 reuses Root proofs and shortens old transcript lifetimes. The Storage test-utils
// gates, four feature contexts and 22 additive cases are unchanged. The new
// writer regressions stay with the default Storage owner (packages-0).
// #4968 keeps detached reads under the default Engine owner (packages-3).
// The four feature contexts and 22 additive cases are unchanged.
// #5056 exercises conditional SkillStore reads in default Server Tools.
// The test-utils gate and additive cases are unchanged.
// #5126 keeps revocation tests in default Tickets (packages-0) and
// Orchestration (packages-3). The test-utils gates and additive cases are unchanged.
// #5174 adds ordinary parent-question regressions in Orchestration (packages-3)
// and Server Tools (packages-4). The test-utils gates and additive cases are unchanged.
// #5198 keeps section staging tests in default Config (packages-4) and
// wait and checkpoint tests in default Storage (packages-0). The four
// feature contexts and 22 additive cases are unchanged.
// #5194 adds unconditional Manager goal and activation paths to ticket_application
// and agent_spawn. Tests stay with server-app-state, server-other, server-tests-1
// and packages-2/3. All four feature contexts and 22 additive cases are unchanged.
// #5253 updates two placement literals in the default ticket_runtime_files
// capacity test. The ticket-runtime-fixtures case, all four feature contexts
// and the 22 additive cases retain their existing owners.
// #5275 covers scheduled parent cluster constraints and durable member
// removal under default config tests. Four contexts and 22 additive cases remain.
// #5338 shares credential recovery across normal and fault-injection builds.
// The four feature contexts and their 22 additive tests keep their owners.
// #5402 keeps peer messaging in default Storage and Permission (packages-0),
// Domain and Tools (packages-2), Engine and Orchestration (packages-3),
// and Server Tools (packages-4). The shared provider distinguishes local
// discovery from the legacy bridge in ticket_runtime (agent-tests-3)
// and ticket_runtime_files and publication (agent-tests-0). Managed Root
// catalogs stay in server-tests-1. Existing test-utils gates, four feature
// contexts and 22 additive cases retain their owners.
// #5370 adds an unconditional TicketApplication guard. Project plan tests
// stay in server-app-state and server-tests-1. Additive cases are unchanged.
// #5426 exercises outcome scheduling and restart in the default Storage
// (packages-0) and Engine (packages-3) suites. Domain (packages-2) adds a
// defaulted port. No changes to test-utils or the 22 additive cases.
// #5497 keeps all test-utils diagnostics in place. The default Server Tools
// (packages-4) suite covers both chat destinations and the Engine (packages-3)
// checks guidance. No feature gate or additive case changed.
// #5506 adds Supervisor history regressions to default Storage (packages-0)
// and inbox matching and recovery cases to default Domain (packages-2).
// Storage's test-utils gates and all 22 additive cases are unchanged.
// #5502 registers goal_dispatch in runner.rs. The dispatch and receipt tests
// run in default Engine (packages-3). The test-utils gate and additive cases are unchanged.
// #5495 touches the existing SubAgent diagnostic call site. Brief tests
// stay in default Engine (packages-3), Server (app-state and tools) and
// tool suites (packages-2/4). Feature gates and additive cases are unchanged.
// Consolidate Ticket publication cfg branches in FileStore::publish_operation.
// The default path still calls publish. The test-utils fault injection and
// workspace_files cases keep their owners. Feature contexts are unchanged.
// #5560 keeps Config key resolution in packages-4. The test-utils gates
// are unchanged. Four ACP isolation cases join the default headless_cli_config
// target in agent-tests-1. All four feature contexts and 22 additive cases retain their owners.
// #5693 keeps Team checks in server-chat, default Storage (packages-0)
// and Engine (packages-3). Attachment identity stays in Storage, with the
// same test-utils gates and additive feature cases.
// #5691 keeps the actor claim helper and response fault injection behind
// their existing test-utils gates. Heartbeat regressions run in default Engine.
// #4169 keeps linked Main reads and their regressions in default Storage
// (packages-0). The open-race fixture is Unix-only. No feature gates changed.
const FEATURE_SOURCE_SHA256 = "a90542319de901015d1ddd226346e1e50bae5912cc266e999766efdad68ca940";
// Child Host admission and startup failure tests retain the existing default
// Storage/Engine/Server owners and unchanged additive contexts.
// Root terminal recovery keeps the existing default owners, four feature
// contexts and 20 additive cases; its nested tests add no producer.
// Reasoning output recovery and task splitting use the existing Engine and LLM owners.


const FEATURE_CONTEXTS = [
  { package: "bamboo-infrastructure", features: ["otel-otlp", "test-utils"], targets: [
    { name: "bamboo_infrastructure", kind: "lib", removed: [DEFAULT_TELEMETRY_CASE], added: [
      "telemetry::config::tests::explicit_guard_shutdown_is_bounded_and_idempotent",
      "telemetry::config::tests::zero_export_sampling_keeps_local_spans_without_sending_them",
      ...["local_otlp_collector_receives_allowlisted_trace_bytes", "retryable_collector_status_is_sent_once",
        "ambient_otel_headers_and_resources_cannot_leak_credentials",
        "unavailable_collector_never_backpressures_spans_and_shutdown_is_bounded", "zero_sample_ratio_exports_no_roots"]
        .map((name) => "telemetry::tests::otlp::" + name)] },
    { name: "test_utils_api", kind: "test", added: ["legacy_command_environment_helpers_remain_available_at_all_public_paths"] }] },
  { package: "bamboo-tickets", features: ["test-utils"], targets: [
    { name: "workspace_files", kind: "test", added: [
      "file_changed_but_receipt_publication_failed_never_repeats_effect",
      "explicit_observed_file_ack_requires_stop_and_releases_only_without_retry_or_acceptance",
      "changed_file_stale_plan_and_one_of_two_effects_never_release_unresolved_claims",
      "metadata_failure_replays_frozen_observation_receipt_and_schema_three_remains_quarantined",
      "offline_observation_uncertain_head_keeps_readonly_until_verified_reopen"] }] },
  { package: "bamboo-agent", features: ["ticket-runtime-fixtures"], targets: [
    { name: "ticket_runtime_publication", kind: "test", added: [
      "actual_intent_exit_before_or_after_head_never_launches_unpublished_or_unknown_work",
      "actual_admission_exit_retains_exact_prepared_run_without_worker_execution",
      "actual_result_exit_recovers_submission_before_broker_ack_without_reexecution",
      "completion_inspect_reports_408_without_retry_or_payload",
      "command_scope_reports_failure_without_retry_or_payload"] },
    { name: "ticket_runtime_files", kind: "test", added: [
      "actual_stopped_native_unknown_file_is_reconciled_offline_without_rewriting_or_acceptance"] }] },
  { package: "bamboo-litellm-llms-types", features: ["schema"], targets: [
    { name: "bamboo_litellm_llms_types", kind: "lib", added: [
      "formats::messages::request::tests::content_block_type_schema_remains_a_string",
      "formats::responses::streaming::tests::event_type_schema_accepts_unknown_strings",
      "tests::wire_type_supports_schema_generation"] }] },
];

const SERVER_FILTERS = [
  ["browser::"],
  ["handlers::agent::chat::"],
  ["handlers::agent::execute::"],
  ["handlers::settings::", "tools::sub_agent_tests::"],
  ["app_state::"],
  ["handlers::"],
  [],
];
const SERVER_LIB_SHARDS = ["server-browser", "server-chat", "server-execute", "server-settings",
  "server-app-state", "server-handlers", "server-other"];
const FEATURE_SHARDS = ["agent-core", "agent-tests-0", "agent-tests-1", "agent-tests-2", "agent-tests-3",
  ...SERVER_LIB_SHARDS, "server-tests-0", "server-tests-1",
  "packages-0", "packages-1", "packages-2", "packages-3", "packages-4"];
const AGENT_INTEGRATION_OVERRIDES = new Map([
  // The additive Ticket owner needs both default catalogs in the same job.
  ["ticket_runtime_publication", 0],
  ["ticket_runtime_files", 0],
  ["ticket_runtime", 3],
  ["actor_recovery", 1],
  // Run the long Actor harnesses in parallel with native Shell verification.
  ["local_actor", 1],
  ["actor_dispatch", 2],
]);
function packageShard(name) {
  if (name === "bamboo-agent") return "agent";
  if (name === "bamboo-server") return "server";
  // Keep the MCP build and its tests off the larger Storage and Tickets shard.
  if (name === "bamboo-mcp") return "packages-2";
  return "packages-" + createHash("sha256").update(name).digest().readUInt32BE(0) % 5;
}
function defaultFeatures(owner) {
  const enabled = new Set(["default"]), pending = ["default"];
  while (pending.length) for (const feature of owner.features?.[pending.pop()] || []) {
    if (Object.hasOwn(owner.features, feature) && !enabled.has(feature)) {
      enabled.add(feature); pending.push(feature);
    }
  }
  return enabled;
}
function integrationTargets(owner, shard) {
  const agent = owner.name === "bamboo-agent", count = agent ? 4 : 2;
  const index = Number(shard.slice(shard.lastIndexOf("-") + 1));
  assert.ok(Number.isInteger(index) && index >= 0 && index < count, "Invalid integration shard");
  const enabled = defaultFeatures(owner);
  return owner.targets.filter((target) => target.test && target.kind.includes("test") &&
    (target["required-features"] || []).every((feature) => enabled.has(feature)))
    .filter((target) => {
      const assigned = agent ? AGENT_INTEGRATION_OVERRIDES.get(target.name) : undefined;
      return (assigned ?? createHash("sha256").update(target.name).digest().readUInt32BE(0) % count) === index;
    }).map((target) => target.name).sort();
}
function defaultShardArguments(owner, shard) {
  const args = cargoArguments(owner);
  if (!shard) return args;
  if (shard === "agent-core") return [...args, "--lib", "--bins"];
  if (shard.startsWith("agent-tests-") || shard.startsWith("server-tests-")) {
    const targets = integrationTargets(owner, shard);
    assert.ok(targets.length, "Integration shard has no targets: " + shard);
    return [...args, ...targets.flatMap((target) => ["--test", target])];
  }
  const index = SERVER_LIB_SHARDS.indexOf(shard);
  if (index >= 0) {
    args.push("--lib", "--", ...SERVER_FILTERS[index],
      ...SERVER_FILTERS.slice(0, index).flat().flatMap((filter) => ["--skip", filter]));
  }
  return args;
}
function selectShard(packages, featureContexts, shard) {
  if (!shard) return { packages, featureContexts };
  assert.ok(FEATURE_SHARDS.includes(shard), "Unknown feature shard: " + shard);
  const group = shard.startsWith("agent-") ? "agent" : shard.startsWith("server-") ? "server" : shard;
  const selected = packages.filter((owner) => packageShard(owner.name) === group);
  assert.ok(selected.length, "Feature shard must contain at least one package: " + shard);
  const names = new Set(selected.map((owner) => owner.name));
  return { packages: selected, featureContexts: featureContexts.filter((context) => names.has(context.package) &&
    (context.package !== "bamboo-agent" || shard === "agent-tests-0") &&
    (context.package !== "bamboo-server" || shard === "server-browser")) };
}

function selectedPackages(metadata) {
  const selected = new Set(metadata.workspace_default_members);
  const recorder = metadata.packages.find((item) => item.name === "bamboo-tool-event-recorder-example");
  assert.ok(recorder && metadata.workspace_members.includes(recorder.id), "Require the existing recorder package");
  selected.add(recorder.id);
  const packages = metadata.packages.filter((item) => selected.has(item.id));
  assert.equal(packages.length, selected.size, "Missing selected workspace package");
  assert.ok(packages.length > 0 && packages.every((item) => item.name !== "bamboo-analytics"),
    "Feature acceptance must retain the existing package boundary");
  for (const item of packages) for (const target of item.targets.filter((target) => target.test)) {
    assert.ok(target.kind.some((kind) => ["lib", "bin", "test"].includes(kind)),
      "Review a new test-bearing target before expanding acceptance: " + item.name + "/" + target.name);
  }
  return packages.sort((a, b) => a.name.localeCompare(b.name, "en"));
}

function sourceFeatureHash(packages, root) {
  const files = new Map();
  function walk(directory) {
    if (!fs.existsSync(directory)) return;
    for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
      const file = path.join(directory, entry.name);
      assert.ok(!entry.isSymbolicLink(), "Review symlinks in feature-sensitive source");
      if (entry.isDirectory()) walk(file);
      else if (entry.isFile() && file.endsWith(".rs")) files.set(file, fs.readFileSync(file, "utf8"));
    }
  }
  for (const owner of packages) for (const directory of ["src", "tests"]) {
    walk(path.join(path.dirname(owner.manifest_path || path.join(root, "Cargo.toml")), directory));
  }
  const attrs = (text) => [...text.matchAll(/#\s*!?\s*\[(?:cfg|cfg_attr)\([\s\S]*?\)\s*\]/g)]
    .filter((match) => /\bfeature\s*=/u.test(match[0]));
  const modules = (text) => [...text.matchAll(/(?:#\[path\s*=\s*"([^"]+)"\]\s*)?(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*;/g)];
  const owned = new Set();
  const queue = [];
  for (const owner of packages) for (const target of owner.targets) {
    if (target["required-features"]?.length && files.has(target.src_path)) {
      owned.add(target.src_path); queue.push(target.src_path);
    }
  }
  function addModules(file, text) {
    for (const match of modules(text)) {
      const directory = path.dirname(file);
      const base = /^(?:lib|main|mod)\.rs$/u.test(path.basename(file)) ? directory : file.slice(0, -3);
      const candidates = match[1] ? [path.join(directory, match[1])]
        : [path.join(base, match[2] + ".rs"), path.join(base, match[2], "mod.rs")];
      const child = candidates.find((candidate) => files.has(candidate));
      if (child && !owned.has(child)) { owned.add(child); queue.push(child); }
    }
  }
  for (const [file, text] of files) for (const attr of attrs(text)) {
    const tail = text.slice(attr.index + attr[0].length);
    const external = tail.match(/^\s*(?:#\[[^\]]+\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+[A-Za-z_]\w*\s*;/u);
    if (external) addModules(file, external[0]);
  }
  while (queue.length) { const file = queue.shift(); addModules(file, files.get(file)); }
  const records = [...files].flatMap(([file, text]) => {
    const expressions = attrs(text).map((match) => match[0].replace(/\s+/gu, " "));
    const featureLines = text.split("\n").filter((line) => /\bfeature\s*=/u.test(line)).map((line) => line.trim());
    if (!expressions.length && !featureLines.length && !owned.has(file)) return [];
    return [{ path: path.relative(root, file).split(path.sep).join("/"),
      sourceSha256: createHash("sha256").update(text).digest("hex"),
      expressions: expressions.sort(), featureLines: featureLines.sort(),
      functions: [...text.matchAll(/\bfn\s+([A-Za-z_]\w*)/g)].map((match) => match[1]).sort(),
      modules: modules(text).map((match) => [match[1] || "", match[2]]).sort() }];
  }).sort((a, b) => a.path.localeCompare(b.path, "en"));
  const features = packages.flatMap((owner) => {
    const entries = Object.entries(owner.features || {}).sort(([a], [b]) => a.localeCompare(b, "en"));
    const required = owner.targets.filter((target) => target["required-features"]?.length)
      .map((target) => [target.name, target.kind, [...target["required-features"]].sort()]);
    return entries.length || required.length ? [[owner.name, entries.map(([name, values]) => [name, [...values].sort()]), required]] : [];
  });
  return createHash("sha256").update(JSON.stringify({ features, records })).digest("hex");
}

function cargoArguments(owner, context, compileOnly = false) {
  const args = ["test", "--locked", "--no-fail-fast", "--message-format=json-render-diagnostics", "-p", owner.name];
  if (context) {
    if (!compileOnly) assert.equal(context.targets.length, 1, "Runtime filters must belong to one target");
    args.push("--features", context.features.join(","));
    for (const target of context.targets) {
      assert.ok(["lib", "test"].includes(target.kind), "Review a new additive target kind");
      if (target.kind === "lib") args.push("--lib");
      else args.push("--test", target.name);
    }
    if (compileOnly) args.push("--no-run");
    else args.push("--", ...context.targets.flatMap((target) => target.added), "--exact", "--color=never");
  } else if (owner.name === "bamboo-storage") {
    args.push("--", ...SERIAL_STORAGE_SELECTORS.flatMap((name) => ["--skip", name]));
  } else if (PLANNER_SERIAL[owner.name]) {
    args.push("--", ...PLANNER_SERIAL[owner.name].names.flatMap(name => ["--skip", name]));
  }
  return args;
}

function canonicalFuturePath(file) {
  const tail = [];
  while (!fs.existsSync(file)) { tail.unshift(path.basename(file)); file = path.dirname(file); }
  return path.join(fs.realpathSync(file), ...tail);
}
function artifacts(log) {
  return log.split("\n").flatMap((line) => {
    try { const value = JSON.parse(line); return value.reason === "compiler-artifact" ? [value] : []; }
    catch { return []; }
  });
}
function compiledExecutable(log, owner, targetDirectory, name, kind) {
  const matches = artifacts(log).filter((item) => item.package_id === owner.id && item.profile?.test === true &&
    item.target?.name === name && item.target.kind?.includes(kind) && item.executable);
  assert.equal(matches.length, 1, "Require one compiled " + owner.name + "/" + name + " executable");
  const binary = path.resolve(matches[0].executable);
  const relative = path.relative(targetDirectory, binary);
  assert.ok(relative && !path.isAbsolute(relative) && relative.split(path.sep)[0] !== "..", "Executable must belong to this job's target");
  const stat = fs.lstatSync(binary);
  assert.ok(stat.isFile() && !stat.isSymbolicLink(), "Executable must be a regular Cargo artifact");
  assert.equal(fs.realpathSync(binary), binary, "Executable cannot traverse a symlink");
  return binary;
}
function sshExecutable(log, owner, targetDirectory) {
  return compiledExecutable(log, owner, targetDirectory, "russh_live", "test");
}
function packageOptions(owner, root, env) {
  const directory = owner.manifest_path ? path.dirname(owner.manifest_path) : root;
  return { cwd: directory, env: { ...env, CARGO_MANIFEST_DIR: directory } };
}
function listCases(binary, options, execute) {
  const result = execute(binary, ["--list", "--format", "terse"], { ...options, encoding: "utf8", maxBuffer: 1024 * 1024 });
  assert.equal(result.status, 0, result.stderr || "Cannot list compiled cases");
  const names = [...result.stdout.matchAll(/^(.+): test\r?$/gm)].map((match) => match[1].replace(/\r$/u, "")).sort();
  assert.equal(names.length, new Set(names).size, "Duplicate test names");
  return names;
}
function successfulCases(log) {
  return [...log.matchAll(/^test (.+) \.\.\. ok\r?$/gm)].map((match) => match[1]).sort();
}
// Reuse default harnesses. A stack overflow aborts the process, so give each
// regression its own libtest thread and process, without changing normal runs.
const STACK_CASES = {
  "bamboo-engine": { shard: packageShard("bamboo-engine"), kind: "lib", target: "bamboo_engine", names: [
    "external_agents::actor_adapter::tests::selected_cancelled_read_history_requires_checkpointed_complete_prefix",
    "runtime::tests::connector_retry::connector_exhaustion_preserves_context_and_never_replays_successful_tools_or_user_input",
  ] },
  "bamboo-agent": { shard: "agent-core", kind: "lib", target: "bamboo_agent", names: [
    "subagent_worker::tests::real_worker_tool_checkpoints_question_before_suspending",
    "subagent_worker::tests::initial_actor_batch_is_ordered_and_admitted_before_first_provider_context",
  ] },
  "bamboo-server": { shard: "server-tests-0", kind: "test", target: "session_compaction", names: [
    "compact_session_dispatches_every_strategy_and_commits_without_a_chat_turn",
    "compact_switch_on_the_same_persisted_chat",
    "dropping_compaction_preserves_the_run_and_releases_its_writer",
    "history_edits_undo_and_reopen_are_fenced_and_preserve_new_turns",
  ] },
};

function runStackCases(binary, names, options, execute = spawnSync) {
  const stackBytes = 2 * 1024 * 1024;
  return names.map(name => {
    const result = execute(binary, ["--exact", name, "--test-threads=1", "--color=never"], {
      cwd: options.cwd, env: { ...options.env, RUST_MIN_STACK: String(stackBytes) },
      encoding: "utf8", timeout: 300_000, killSignal: "SIGKILL", maxBuffer: 16 * 1024 * 1024,
    });
    const log = (result.stdout || "") + (result.stderr || "");
    const passed = successfulCases(log);
    const ok = !result.error && result.status === 0 && passed.length === 1 && passed[0] === name;
    if (options.echoLog) {
      process.stdout.write("2 MiB " + name + " " + (ok ? "passed" : "failed") + "\n");
      if (!ok) process.stderr.write((result.error?.message || result.signal || "") + "\n" + log);
    }
    return { name, stackBytes, ok, status: result.status, signal: result.signal, error: result.error?.message };
  });
}

function runSerialStorage(binary, options, execute = spawnSync) {
  const names = listCases(binary, options, execute);
  const selected = names.filter((name) => SERIAL_STORAGE_SELECTORS.some((filter) => name.includes(filter)));
  assert.deepEqual(selected, names.filter((name) => SERIAL_STORAGE_FILTERS.some((filter) => name.includes(filter))),
    "Canonical exclusions must preserve the original serial catalog");
  for (const prefix of SERIAL_STORAGE_FAMILIES) assert.ok(selected.some((name) => name.startsWith(prefix)), "Missing " + prefix);
  assert.deepEqual(selected.filter((name) => name.startsWith(SERIAL_STORAGE_FAMILIES[0])).map((name) => name.slice(SERIAL_STORAGE_FAMILIES[0].length)).sort(),
    [...ROOT_BIRTH_CASES].sort(), "Retain the four Root birth regressions");
  const result = execute(binary, [...SERIAL_STORAGE_FILTERS, "--test-threads=1", "--color=never"],
    { ...options, encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
  const log = (result.stdout || "") + (result.stderr || "");
  fs.writeFileSync(options.logPath, log);
  if (options.echoLog) process.stdout.write(log);
  assert.equal(result.status, 0, "Serial storage acceptance failed");
  const summaries = [...log.matchAll(/test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored;/g)];
  assert.equal(summaries.length, 1);
  assert.ok(Number(summaries[0][1]) > 4 && Number(summaries[0][2]) === 0 && Number(summaries[0][3]) === 0);
  assert.deepEqual(successfulCases(log), selected, "Every serial storage case executes once");
  assert.equal(selected.length, Number(summaries[0][1]));
  return result;
}
function runPlannerSerial(binary, owner, catalog, options, execute = spawnSync) {
  const recipe = PLANNER_SERIAL[owner.name];
  assert.ok(recipe, "Unregistered Planner library graph");
  const selected = listCases(binary, options, execute).filter(name => name.includes(recipe.filter));
  assert.deepEqual(selected, [...recipe.names].sort(), "Planner serial catalog changed; review its owner");
  for (const [target, names] of Object.entries(catalog)) if (target !== "lib/" + recipe.target) {
    assert.ok(!names.some(name => name.includes(recipe.filter)), "Planner exclusion cannot hide another target");
  }
  const before = executableHash(binary);
  const fd = fs.openSync(options.logPath, "w");
  let result;
  try { result = execute(binary, [recipe.filter, "--test-threads=1", "--color=never"], { ...options, stdio: ["ignore", fd, fd] }); }
  finally { fs.closeSync(fd); }
  assert.ok(fs.statSync(options.logPath).size <= 16 * 1024 * 1024, "Planner serial log exceeds its bound");
  const log = fs.readFileSync(options.logPath, "utf8");
  if (options.echoLog) process.stdout.write(log);
  assert.ok(!result.error && result.status === 0, "Planner serial runtime failed");
  const counts = parseCounts(log, selected.map(name => ({ name, ignored: false })),
    catalog["lib/" + recipe.target].length - selected.length);
  assert.equal(counts.passed, selected.length);
  assert.equal(counts.failed + counts.ignored, 0);
  assert.equal(executableHash(binary), before, "Planner must retain the original compiled library");
  return { status: 0, cases: selected, executable: binary, sha256: before, counts };
}

function artifactKey(item) {
  return JSON.stringify([item.package_id, item.target.name, item.target.kind, item.features, item.profile, item.filenames, item.executable]);
}
function executableHash(file) {
  const hash = createHash("sha256"), block = Buffer.alloc(1024 * 1024), fd = fs.openSync(file, "r");
  try { let size; while ((size = fs.readSync(fd, block, 0, block.length, null))) hash.update(block.subarray(0, size)); }
  finally { fs.closeSync(fd); }
  return hash.digest("hex");
}
function evidence(item) {
  assert.ok(Array.isArray(item.features) && typeof item.fresh === "boolean" && item.profile && item.target);
  return { package_id: item.package_id, target: { name: item.target.name, kind: item.target.kind },
    features: item.features, profile: item.profile, fresh: item.fresh, filenames: item.filenames, executable: item.executable };
}
function validateFeatureCatalog(context, previous, current) {
  assert.ok(previous, "Require the independently tested default catalog");
  assert.deepEqual(Object.keys(current).sort(), context.targets.map((target) => target.kind + "/" + target.name).sort());
  for (const target of context.targets) {
    const key = target.kind + "/" + target.name, before = previous[key] || [], after = current[key];
    assert.deepEqual(after.filter((name) => !before.includes(name)), [...target.added].sort(), "Unowned additive cases: " + key);
    assert.deepEqual(before.filter((name) => !after.includes(name)), [...(target.removed || [])].sort(), "Unowned removed default cases: " + key);
  }
}

function runFeatureTests({ root = process.cwd(), environment = process.env, execute = spawnSync,
  runSsh, runSerial = runSerialStorage, echoLog = true, featureContexts = FEATURE_CONTEXTS,
  sourceCatalogSha = FEATURE_SOURCE_SHA256 } = {}) {
  root = fs.realpathSync(root);
  const targetDirectory = canonicalFuturePath(path.resolve(root, environment.CARGO_TARGET_DIR || "target/feature-tests"));
  const relative = path.relative(root, targetDirectory);
  assert.ok(relative && !path.isAbsolute(relative) && relative.split(path.sep)[0] !== "..", "Require one owned target inside this checkout");
  fs.mkdirSync(targetDirectory, { recursive: true });
  const env = { ...environment, CARGO_TARGET_DIR: fs.realpathSync(targetDirectory) };
  const metadata = execute("cargo", ["metadata", "--locked", "--format-version", "1", "--no-deps"],
    { cwd: root, env, encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
  assert.equal(metadata.status, 0, metadata.stderr || "Cannot inspect packages");
  const workspace = JSON.parse(metadata.stdout);
  const allPackages = selectedPackages(workspace);
  assert.equal(sourceFeatureHash(allPackages, root), sourceCatalogSha,
    "Feature-sensitive source changed; review and update its explicit case ownership before admission");
  for (const context of featureContexts) assert.ok(allPackages.some((owner) => owner.name === context.package),
    "Missing feature owner: " + context.package);
  const selection = selectShard(allPackages, featureContexts, environment.BAMBOO_FEATURE_SHARD);
  const packages = selection.packages;
  featureContexts = selection.featureContexts;
  const directory = fs.mkdtempSync(path.join(environment.RUNNER_TEMP || os.tmpdir(), "bamboo-feature-tests-"));
  const contexts = [], defaults = new Map();
  const docOwner = environment.BAMBOO_FEATURE_SHARD === "agent-core" || environment.BAMBOO_FEATURE_SHARD === "server-tests-0"
    ? packages[0] : null;
  const plan = [...packages.map((owner) => ({ label: "default-" + owner.name })),
    ...(docOwner ? [{ label: "default-doc-" + docOwner.name }, { label: "default-examples-" + docOwner.name }] : []),
    ...featureContexts.map((context) => ({ label: "feature-" + context.package, features: context.features, targets: context.targets }))];
  const finished = [], source = { root, sourceCatalogSha,
    controllerSha256: createHash("sha256").update(fs.readFileSync(__filename)).digest("hex"),
    event: Object.fromEntries(["GITHUB_REPOSITORY", "GITHUB_SHA", "GITHUB_WORKFLOW_SHA", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"]
      .map((key) => [key, environment[key] || null])) };
  function checkpoint(phase, current, command = null, complete = false) {
    // Diagnostics only: never read this file as a resume/skip or acceptance input.
    // Rename within the existing evidence directory retains the last whole snapshot
    // if this controller is killed while writing the next one.
    const temporary = path.join(directory, "progress.json.tmp");
    fs.writeFileSync(temporary, JSON.stringify({ diagnosticOnly: true, complete, phase, current, command,
      source, targetDirectory: env.CARGO_TARGET_DIR, plan, finished, contexts }, null, 2) + "\n");
    fs.renameSync(temporary, path.join(directory, "progress.json"));
  }
  checkpoint("planned", null);
  function cargo(label, args) {
    checkpoint("cargo", label, ["cargo", ...args]);
    const logPath = path.join(directory, label + ".log"), fd = fs.openSync(logPath, "wx");
    let result;
    const startedAt = performance.now();
    try { result = execute("cargo", args, { cwd: root, env, stdio: ["ignore", fd, "inherit"] }); }
    finally { fs.closeSync(fd); }
    const durationMs = Math.round(performance.now() - startedAt);
    assert.ok(fs.statSync(logPath).size <= 64 * 1024 * 1024, "Cargo evidence exceeds its bound");
    const log = fs.readFileSync(logPath, "utf8"), units = artifacts(log);
    if (echoLog) process.stdout.write(log.split("\n").filter((line) => !line.startsWith("{")).join("\n"));
    const receipt = { label, command: ["cargo", ...args], targetDirectory: env.CARGO_TARGET_DIR, durationMs,
      status: result.error ? 1 : result.status ?? 1, artifacts: units.map(evidence) };
    contexts.push(receipt);
    checkpoint("cargo-finished", label, receipt.command);
    return { receipt, log, units };
  }
  function catalog(run, owner) {
    checkpoint("catalog", run.receipt.label);
    const rows = run.units.filter((item) => item.package_id === owner.id && item.profile.test && item.executable);
    const result = {};
    for (const row of rows) {
      const kind = row.target.kind.find((value) => ["lib", "bin", "test"].includes(value));
      assert.ok(kind, "Review a new harness kind");
      const key = kind + "/" + row.target.name;
      assert.ok(!result[key], "Duplicate harness");
      const binary = compiledExecutable(run.log, owner, env.CARGO_TARGET_DIR, row.target.name, kind);
      result[key] = listCases(binary, packageOptions(owner, root, env), execute);
    }
    return result;
  }
  for (const owner of packages) {
    let run;
    try {
      run = cargo("default-" + owner.name, defaultShardArguments(owner, environment.BAMBOO_FEATURE_SHARD));
      run.receipt.catalog = catalog(run, owner);
      defaults.set(owner.name, run.receipt.catalog);
      const stack = STACK_CASES[owner.name];
      if (stack && env.BAMBOO_STACK_REGRESSIONS === "1" &&
          (!env.BAMBOO_FEATURE_SHARD || stack.shard === env.BAMBOO_FEATURE_SHARD)) {
        const binary = compiledExecutable(run.log, owner, env.CARGO_TARGET_DIR, stack.target, stack.kind);
        checkpoint("stack-regressions", run.receipt.label);
        run.receipt.stackCases = runStackCases(binary, stack.names, { ...packageOptions(owner, root, env), echoLog }, execute);
        if (run.receipt.stackCases.some(item => !item.ok)) run.receipt.status ||= 1;
      }
      if (owner.name === "bamboo-infrastructure") {
        assert.ok(run.receipt.catalog["lib/bamboo_infrastructure"]?.includes(DEFAULT_TELEMETRY_CASE),
          "Default-only production telemetry witness must remain compiled");
        if (run.receipt.status === 0) assert.ok(successfulCases(run.log).includes(DEFAULT_TELEMETRY_CASE),
          "Default-only production telemetry witness must execute");
      }
      if (PLANNER_SERIAL[owner.name]) {
        const recipe = PLANNER_SERIAL[owner.name];
        const unit = run.units.find(item => item.package_id === owner.id && item.target.name === recipe.target && item.profile.test);
        assert.deepEqual(unit?.features, [], "Planner's standalone default feature graph changed");
        assert.ok(unit.profile.opt_level === "0" && unit.profile.debuginfo === 0 && unit.profile.debug_assertions && unit.profile.overflow_checks,
          "Planner reuses A's canonical test profile, not an ABI/unwind variant");
        // Retain each standalone dependency graph. The frontend flag cannot
        // change either library graph: neither contains the server.
        const dependencyFeatures = owner.name === "bamboo-engine"
          ? { "bamboo-config": [], "bamboo-infrastructure": ["test-utils"] }
          : { "bamboo-config": ["test-utils"], "bamboo-infrastructure": [] };
        run.receipt.plannerDefaultGraph = Object.entries(dependencyFeatures).map(([name, features]) => {
          const dependency = workspace.packages.find(item => item.name === name);
          assert.ok(dependency, "Missing Planner graph dependency");
          const rows = run.units.filter(item => item.package_id === dependency.id && item.target.kind.includes("lib") && !item.profile.test);
          assert.equal(rows.length, 1, "Planner dependency must have one original lib unit");
          assert.deepEqual(rows[0].features, features, "Planner default graph changed; review ownership");
          return evidence(rows[0]);
        });
        const server = workspace.packages.find(item => item.name === "bamboo-server");
        assert.ok(!server || !run.units.some(item => item.package_id === server.id), "Planner library graph cannot acquire a frontend mode");
        const binary = compiledExecutable(run.log, owner, env.CARGO_TARGET_DIR, recipe.target, "lib");
        checkpoint("planner-serial", run.receipt.label);
        run.receipt.plannerSerial = runPlannerSerial(binary, owner, run.receipt.catalog,
          { ...packageOptions(owner, root, env), logPath: path.join(directory, "planner-serial-" + owner.name + ".log"), echoLog }, execute);
      }
      if (owner.name === "bamboo-storage") {
        const binary = compiledExecutable(run.log, owner, env.CARGO_TARGET_DIR, "bamboo_storage", "lib");
        checkpoint("storage-serial", run.receipt.label);
        const serial = runSerial(binary, { ...packageOptions(owner, root, env),
          logPath: path.join(directory, "storage-serial.log"), echoLog }, execute);
        run.receipt.serialStatus = serial.error ? 1 : serial.status ?? 1;
        run.receipt.status ||= run.receipt.serialStatus;
      }
      if (owner.name === "bamboo-broker") {
        const binary = sshExecutable(run.log, owner, env.CARGO_TARGET_DIR);
        const sshEnv = { ...packageOptions(owner, root, env).env, BAMBOO_RUSSH_TEST_EXECUTABLE: binary };
        checkpoint("live-ssh", run.receipt.label);
        const ssh = runSsh ? runSsh(binary, { cwd: root, env: sshEnv })
          : execute("bash", ["scripts/run-russh-live.sh"], { cwd: root, env: sshEnv, stdio: "inherit" });
        run.receipt.sshStatus = ssh.error ? 1 : ssh.status ?? 1;
        run.receipt.status ||= run.receipt.sshStatus;
      }
    } catch (error) {
      if (!run) contexts.push({ label: "default-" + owner.name, status: 1, error: error.message });
      else { run.receipt.status ||= 1; run.receipt.error = error.message; }
      if (echoLog) process.stderr.write(owner.name + ": " + error.message + "\n");
    }
    finished.push("default-" + owner.name);
    checkpoint("context-finished", "default-" + owner.name);
  }
  if (docOwner) {
    const commands = [
      ["default-doc-" + docOwner.name, ["test", "--locked", "--no-fail-fast", "--message-format=json-render-diagnostics", "-p", docOwner.name, "--doc"]],
      ["default-examples-" + docOwner.name, ["build", "--locked", "--profile", "test", "--message-format=json-render-diagnostics", "-p", docOwner.name, "--examples"]],
    ];
    for (const [label, args] of commands) {
      try { cargo(label, args); }
      catch (error) { contexts.push({ label, status: 1, error: error.message }); }
      finished.push(label);
      checkpoint("context-finished", label);
    }
  }
  for (const context of featureContexts) {
    let compile;
    try {
      const owner = packages.find((item) => item.name === context.package);
      assert.ok(owner, "Missing feature owner: " + context.package);
      compile = cargo("feature-build-" + owner.name, cargoArguments(owner, context, true));
      assert.equal(compile.receipt.status, 0, "Feature compilation failed");
      const current = catalog(compile, owner), previous = defaults.get(owner.name);
      compile.receipt.catalog = current;
      validateFeatureCatalog(context, previous, current);
      const units = new Set(compile.units.map(artifactKey));
      const targets = context.targets.map((target) => {
        assert.ok(target.added.length, "A runtime target needs explicit additive cases");
        const executable = compiledExecutable(compile.log, owner, env.CARGO_TARGET_DIR, target.name, target.kind);
        return { target, executable, sha256: executableHash(executable) };
      });
      compile.receipt.targetExecutables = targets.map(({ target, executable, sha256 }) => ({ name: target.name, kind: target.kind, executable, sha256 }));
      for (const selected of targets) {
        const { target, executable, sha256 } = selected;
        const label = "feature-run-" + owner.name + "-" + target.kind + "-" + target.name;
        let runtime;
        try {
          // Filters belong to one harness, even when another target has the same name.
          runtime = cargo(label, cargoArguments(owner, { ...context, targets: [target] }));
          runtime.receipt.target = { name: target.name, kind: target.kind, executable, sha256 };
          assert.equal(runtime.receipt.status, 0, "Additive feature runtime failed");
          assert.deepEqual(successfulCases(runtime.log), [...target.added].sort(), "Run only this target's additive cases once");
          const keys = runtime.units.map(artifactKey);
          assert.equal(new Set(keys).size, keys.length, "Duplicate runtime compiler units");
          assert.ok(keys.every((key) => units.has(key)), "Runtime units must belong to the original compilation");
          assert.ok(runtime.units.every((item) => item.fresh), "Feature runtime must reuse its existing Cargo artifacts");
          assert.equal(compiledExecutable(runtime.log, owner, env.CARGO_TARGET_DIR, target.name, target.kind), executable);
          assert.equal(executableHash(executable), sha256, "Runtime must retain the original target executable bytes");
          runtime.receipt.cases = [...target.added].sort();
        } catch (error) {
          if (!runtime) contexts.push({ label, status: 1, error: error.message });
          else { runtime.receipt.status ||= 1; runtime.receipt.error = error.message; }
          if (echoLog) process.stderr.write(label + ": " + error.message + "\n");
        }
      }
    } catch (error) {
      if (!compile) contexts.push({ label: "feature-" + context.package, status: 1, error: error.message });
      else { compile.receipt.status ||= 1; compile.receipt.error = error.message; }
      if (echoLog) process.stderr.write(context.package + ": " + error.message + "\n");
    }
    finished.push("feature-" + context.package);
    checkpoint("context-finished", "feature-" + context.package);
  }
  for (const receipt of contexts) fs.writeFileSync(path.join(directory, receipt.label + ".json"), JSON.stringify(receipt, null, 2) + "\n");
  const status = contexts.find((context) => context.status !== 0)?.status || 0;
  if (environment.GITHUB_STEP_SUMMARY) fs.appendFileSync(environment.GITHUB_STEP_SUMMARY,
    "Feature Unit/E2E: " + packages.length + " independent default package contexts; " + featureContexts.length +
    " explicit additive feature contexts; one owned target directory. Status: " + status + ".\n");
  checkpoint("finished", null, null, status === 0 && finished.length === plan.length &&
    contexts.length === packages.length + (docOwner ? 2 : 0) + featureContexts.reduce((count, context) => count + 1 + context.targets.length, 0));
  return { status, contexts, directory, packages: packages.map((item) => item.name) };
}

module.exports = { STACK_CASES, runStackCases, selectedPackages, sourceFeatureHash, cargoArguments, compiledExecutable, sshExecutable, runSerialStorage,
  FEATURE_SHARDS, SERVER_FILTERS, SERVER_LIB_SHARDS, packageShard, integrationTargets, defaultShardArguments, selectShard,
  SERIAL_STORAGE_FAMILIES, SERIAL_STORAGE_FILTERS, SERIAL_STORAGE_SELECTORS, ROOT_BIRTH_CASES, PLANNER_SERIAL, runPlannerSerial,
  DEFAULT_TELEMETRY_CASE, FEATURE_SOURCE_SHA256, FEATURE_CONTEXTS, validateFeatureCatalog, runFeatureTests };
if (require.main === module) {
  try { process.exitCode = runFeatureTests().status; }
  catch (error) { process.stderr.write(error.message + "\n"); process.exitCode = 1; }
}
