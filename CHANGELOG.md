# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).
Historical `0.x` releases followed [Semantic Versioning](https://semver.org/spec/v2.0.0.html);
since then the project ships **date-versioned nightly releases** (see below).

## [Unreleased] — nightly (date-versioned)

Since `0.3.0` the project ships **date-versioned nightly releases** (e.g. `2026.7.x`)
cut by the release train, rather than SemVer point releases. Changes between
nightlies are tracked in the git history and merged PRs (the source of truth);
the SemVer sections below are retained for the historical `0.x` releases.

### Added

- Let a trusted editor approve or reject a tool once during the original
  prompt with `bamboo acp --ask-client` (#5455).
- Pin ACP sessions to an active Project with `--project-id`. Limit the
  native Read tool to approved session directories with `--read-root`
  (#5458, #5481).
- Allow a trusted ACP client to append instructions to one session with
  `bamboo acp --allow-system-prompt` (#5465).
- Choose an approved model for the next ACP turn in one session.
  An explicit `--model` keeps the connection pinned (#5460).
- Send unsaved text and PNG or JPEG screenshots from ACP editors.
  Screenshots require explicit Vision support on the selected model (#5462).
- Resume a private native session across scheduler restarts with
  `bamboo acp --session-dir` and ACP `session/resume`. The explicit
  `--isolated` flag is optional with `--session-dir` (#5573, #5586).
- Run `bamboo acp --isolated` for scheduled jobs that need existing provider
  settings and a fresh session history for each connection (#5560).
- Let owners opt a project goal into time-limited, read-only monitoring
  after a standalone server restarts. A paired device can check the latest
  result or revoke consent. Dispatch still requires manual resume (#5373).
- Let a new local member with an explicit project or global profile assign
  an inspection to a built-in explorer or reviewer and wait for its result.
  The inspector gets a subset of the member's file tools. Both keep their
  existing peer messaging rules (#5494).
- Let owners opt a coding Ticket into one correction for an existing GitHub
  pull request. Project Managers report the checked commit, CI, review and
  next action. Approval and merge decisions stay with the owner (#5372).
- Restrict scheduled Workers to an operator-managed cluster. The Host checks
  current membership before sending work and batches capacity observations
  across the pool. Clearing the last member now persists across Host restarts
  (#5275).
- Give each Project Manager a goal, acceptance criteria and optional Ready Work
  dispatch. Receive progress and blockers in Personal Bot. By default the owner
  resumes each project after a Host restart (#5194).
- Use the default Supervisor conversation as Personal Bot to check a personal
  agenda, track replies you are waiting for and manage one-off to-dos and
  reminders. Existing conversations keep their history and title (#5129).
- Remind the owner once at 15 minutes and deny only the unanswered invocation at 30 minutes for new server tool approvals (#4874).
- Let the browser tool run a separate temporary Chromium process with its own tabs and login state (#4498).

- Validate up to five reviewed, non-overlapping dev PRs in one integration PR and show the member commits in the release source.

- Require queue admission for dev pull requests and bind it to the reviewed head, dev revision, and CI attempt.

- Queue a reviewed feature head for a normal dev merge and verify its release source on each dev push.

- Publish scope-specific Ledger creation, update, and cancellation notices through the account stream (#3579).

- Scoped worker pools support per-machine permission modes, atomic slot
  selection across concurrent parents and bounded retries before reservation (#5253).

- Attach optional reference text to a new local team assignment. The member
  sees the title and size and can read just that brief on demand (#5495).

### Changed

- Shorten startup instructions for new Agent Team Workers and built-in members.
  They can reply in plain language unless asked for a format. Coordinators get
  shorter reminders after assigning work or receiving a reply (#5572).

- Deliver a member’s first task and follow-ups through one `SubAgent` chat interface. The first message and the assignment are saved together (#5497).
- Overlap missing Jiandu and Nova version checks with local setup in the default one-shot CLI. Downloads and installation still wait for session admission and local service reconciliation.
- New OpenAI setups and the Docker example use `gpt-6.3-astra`. Unpinned
  OpenAI accounts use Responses for this model so agent tools work on the
  first request (#3918).
- Help an ordinary coordinator distinguish repeated batches from a single lookup, reserve room for verification and avoid rereading a member’s inputs. Shorten confirmed read notices on the model request (#5498).
- Raised the minimum supported Rust version from 1.84 to 1.95 to match the
  locked dependency graph, with an explicit MSRV CI lane and graph audit.
- Local peer questions and replies can use `message_fields` to check the count
  and format of ASCII identifiers before sending. Free text remains supported (#5496).

### Fixed

- Preserve reasoning effort during output-limit recovery. If Chat Completions
  cuts off one private client function's JSON arguments, discard the fragment
  and ask once for a smaller, complete step within budget (#5718).
- Explain blocked Nova integration upgrades and preserve the old installation
  when the previous registration or its settings cannot be verified (#5351).
- Keep session metrics consistent when a round finishes while its tool
  decisions and results are being read (#5660).
- Agent Team now checks the preceding investigation for serial lookups before suggesting a split across file entries. Explicit assignments still take priority (#5556).

- Release optional retrieval evidence when it would keep the window at the
  compression trigger after archival (#5205).

- A targeted Agent Team wait can return a worker’s completed report after
  a direct clarification when the original dispatch and answer still match (#5155).

- Preserve running and accepted Work when a replaced dependency changes. Project
  Managers now use the same dependency check for Supervisor review.

- Keep a synchronized dev PR at the front during review and through long CI runs once reviewed.

- Explain MCP initialization failures with bounded, credential-free diagnostics
  and distinguish partial runtime reloads from pre-commit rejection (#4230).
- Report malformed tool arguments as argument errors rather than permission
  failures, while retaining actual permission denials and check failures (#4238).
- Let a Project Manager start an independent Session with its first instruction,
  without creating or dispatching a Ticket (#3798).
- Reject Responses requests with more than 128 tool entries before conversion
  output reservation or tool processing (#1799).

## [0.3.0] - 2026-02-26

### Security
- Provider API keys are now encrypted at rest in `config.json` and are never returned via API (masked placeholders only).
- MCP SSE header values and MCP stdio env var values are now encrypted at rest in `config.json` and are never returned via API (masked placeholders only).

## [0.2.12] - 2026-02-26

### Changed
- Configuration is now fully unified in `config.json` (single entry/exit): keyword masking, model mappings, MCP server config, and permissions are persisted through the unified config.

### Fixed
- MCP server management endpoints now persist changes to the unified config (no more drift between runtime and disk).

## [0.2.11] - 2026-02-26

### Fixed
- Copilot auth endpoints now honor configured HTTP/HTTPS proxy settings (company network support).
- Built-in `http_request` tool now honors the same configured proxy settings (consistent outbound networking).

## [0.2.10] - 2026-02-26

### Added
- Tool execution streaming: tools can now emit incremental output events while running (SSE `tool_token`).
- Claude Code CLI integration: optional built-in `claude_code` tool (auto-enabled when `claude` is discoverable) that runs with `--output-format stream-json` and streams output.

### Changed
- Streaming: tool-emitted `token` events are treated as tool-scoped output (`tool_token`) instead of mixing into assistant text streaming.
- Model limits: added a built-in context window entry for `gpt-4.1` (defaults to 128k; override via user config if needed).

### Fixed
- Claude Code CLI: always pass `--verbose` when using `-p/--print` with `--output-format=stream-json` (required by Claude Code).

## [0.2.9] - 2026-02-25

### Added
- Copilot: support selecting and persisting a provider-specific default model via `providers.copilot.model`.
- Copilot: OpenAI-compatible `/v1/chat/completions` now forwards the resolved model to Copilot upstream requests.

### Changed
- Settings: clarified that `POST /bamboo/settings/provider` already saves + reloads provider configuration (so a separate reload call is typically unnecessary).

## [0.2.8] - 2026-02-25

### Removed (Breaking)
- Removed the legacy `bamboo_agent::agent::server::state::AppState` type/module; Bamboo now has a single unified `AppState`.
  - **Migration**: use `bamboo_agent::server::app_state::AppState` (or `bamboo_agent::server::AppState`) everywhere.
- Removed legacy server implementations/modules:
  - `bamboo_agent::agent::server` (legacy Actix server)
  - `bamboo_agent::web_service` (proxy server)
- Removed the legacy `/api/v1/stream/{session_id}` endpoint. Use `POST /api/v1/execute/{session_id}` + `GET /api/v1/events/{session_id}`.

### Fixed
- Fixed Actix `Data<T>` extractor mismatches that could cause runtime failures (e.g. `/anthropic/v1/messages`) when the wrong `AppState` type was required by handlers.

## [0.2.6] - 2025-02-25

### Fixed - Critical Production Blockers

#### Security
- **SECURITY**: Fixed API key leak in `bamboo config` command - secrets now redacted by default
  - Added `--show-secrets` flag to explicitly show API keys when needed
  - Prevents API keys from appearing in shell history, CI logs, or screen sharing

#### Configuration System
- **CRITICAL**: Fixed `--data-dir` flag not being honored by running server
  - Server now correctly loads configuration from specified data directory
  - `AppState::new()` and `reload_config()` use `Config::from_data_dir()`
  - Fixes potential data corruption and security issues

#### Documentation
- **HIGH**: Fixed documentation drift in configuration module
  - Updated config file location to `${BAMBOO_DATA_DIR}/config.json` (default `${HOME}/.bamboo/config.json`; was incorrectly showing XDG paths)
  - Removed TOML format references (actual format is JSON only)
  - Fixed environment variable name: `BAMBOO_HEADLESS` (was incorrectly `BAMBOO_HEADLESS_AUTH`)
  - Removed mentions of `HTTP_PROXY`/`HTTPS_PROXY` (explicitly ignored by implementation)
  - Documented correct priority order: CLI > Env > File > Defaults
  - Converted all provider configuration examples from TOML to JSON

### Changed

#### Default Provider
- **CHANGED**: Default provider reverted from "copilot" to "anthropic"
  - **Reason**: Copilot OAuth2 authentication is difficult to test and mock in CI/CD environments
  - **Impact**: New installations will use Anthropic by default (requires API key)
  - **Migration**: Users wanting Copilot should explicitly set `provider: "copilot"` in config
  - **Future**: Copilot will be re-introduced as default in v0.4.0 with proper test infrastructure

- Configuration documentation now accurately reflects implementation behavior
- All provider configuration examples use JSON format consistently

### Architecture
- Unified configuration system with single `Config` struct
- Proper priority ordering: CLI arguments > Environment variables > Config file > Code defaults
- Server configuration (port, bind, workers, static_dir) now part of unified Config

### Known Issues (Lower Priority)
- `--workers` CLI flag is parsed but not wired to server (uses default worker count)
- `--static-dir` CLI flag is parsed but not wired to server
- These are documented and can be addressed in future release

### Files Modified
- `src/core/config.rs` - Reverted default provider to "anthropic"
- `src/server/app_state.rs` - Fixed data_dir usage in config loading
- `src/server/handlers/agent_api.rs` - Fixed `get_claude_dir()` to create directory if missing
- `src/bin/bamboo.rs` - Added `--show-secrets` flag and secret redaction
- `tests/e2e/copilot_auth.rs` - Updated test for new default provider
- `Cargo.toml` - Version bump to 0.2.6

### Migration Notes
- **Default Provider Change**: If you relied on implicit "copilot" default, explicitly set in config:
  ```json
  {
    "provider": "copilot"
  }
  ```
- **No other breaking changes** - 100% backward compatible for existing configurations
- Users can optionally add `server` section to config.json (defaults used if omitted)
- Environment variable `BAMBOO_HEADLESS_AUTH` deprecated, use `BAMBOO_HEADLESS`

### Deployment Status
✅ **READY FOR PRODUCTION DEPLOYMENT**

All critical production blockers from Codex review Round 3 have been fixed.

## [0.2.0] - 2026-02-24

### 🎉 Major Refactoring: Unified Server Architecture

This release consolidates `web_service` and `agent::server` into a unified `server/` module
and unifies all HTTP handlers with explicit routing.

### Added

- **Unified server module** (`src/server/`)
  - Single `AppState` with direct provider access (eliminates proxy pattern)
  - Unified metrics infrastructure
  - Comprehensive migration guide in README.md and MIGRATION.md

- **Explicit routing system**
  - All routes now use explicit `web::route()` registration
  - No more `#[get]`, `#[post]` macros in handlers
  - Single source of truth in `src/server/routes.rs` (~120 routes)

- **Unified handler terminology**
  - All HTTP handlers consolidated under `src/server/handlers/`
  - Agent handlers: `handlers/agent/` (chat, execute, events, etc.)
  - Provider handlers: `handlers/*.rs` (openai, anthropic, gemini, etc.)

- **Server modes**
  - `run()` - Desktop mode (localhost only, no rate limiting)
  - `run_with_bind()` - Docker mode (custom bind, rate limiting)
  - `run_with_bind_and_static()` - Production with frontend serving

- **Module organization**
  - New `server::routes` module with route configuration
  - New `server::server` module with entry points
  - New `server::config` module with CORS/security headers
  - New `server::metrics` module with unified infrastructure

### Changed

- **BREAKING** (with backward compatibility):
  - Deprecated `agent::server` module → use `server` instead
  - Deprecated `web_service` module → use `server` instead
  - Old imports still work with deprecation warnings

- **Handlers structure**:
  - `src/server/handlers/*.rs` → `src/server/handlers/agent/*.rs` (core handlers)
  - `src/server/controllers/*.rs` → `src/server/handlers/*.rs` (provider handlers)
  - All handlers unified with consistent terminology

- **Route registration**:
  - From: Macro-based (`#[get("/path")]`)
  - To: Explicit (`.route("/path", web::get().to(handler))`)
  - All ~120 routes now explicitly registered

- **State management**:
  - Single unified `AppState` instead of dual state
  - Direct provider access instead of HTTP callbacks to self

- **Code organization**:
  - Eliminated 24 duplicate route registrations (54 → 30, 44% reduction)
  - Removed proxy pattern (`build_agent_state()` function)
  - Cleaner module structure

### Removed

- Duplicate route definitions (24 routes eliminated)
- Proxy pattern with HTTP callbacks to self
- Routing macros in favor of explicit registration
- ~430 lines of redundant code

### Fixed

- Async test blocking issue in `app_state::tests`
- Config save/load tests now use temp paths for CI compatibility
- HTTP request tests opt-in via `BAMBOO_TEST_NETWORK=1` environment variable

### Migration Guide

#### For Library Users

Old (deprecated but still works):
```rust
// NOTE: this legacy import path was removed in v0.2.8.
// use bamboo_agent::agent::server::state::AppState;
use bamboo_agent::web_service::WebService;
use bamboo_agent::agent::server::handlers;
```

New (recommended):
```rust
use bamboo_agent::server::AppState;
use bamboo_agent::server::WebService;
use bamboo_agent::server::handlers;
```

#### For Contributors

- All HTTP handlers are in `src/server/handlers/`
- Use explicit route registration in `src/server/routes.rs`
- No more `#[get]`, `#[post]`, etc. macros

### Stats

- **Files changed**: 63
- **Lines added**: +599
- **Lines removed**: -1029
- **Net change**: -430 lines (cleaner codebase!)
- **Tests**: 867/867 passing (100%)
- **Duplicate routes eliminated**: 24 (44% reduction)
- **Commits**: 8 major commits over 2-3 days
- Eliminated proxy pattern (`build_agent_state`)
- Unified state management (single AppState)
- All 866 tests updated and passing

### Fixed
- Async test blocking issue in `app_state::tests::test_app_state_creation`

### Migration Guide

#### Before v0.2.0
```rust
use bamboo_agent::agent::server::AppState;
use bamboo_agent::web_service::WebService;
```

#### After v0.2.0
```rust
use bamboo_agent::server::AppState;
use bamboo_agent::server::WebService;
```

All old imports still work with deprecation warnings. See MIGRATION.md for details.

## [0.1.2] - 2026-02-23

### Added
- Initial release on crates.io
- Multi-LLM provider support (OpenAI, Anthropic, Gemini, Copilot)
- Built-in HTTP server with Actix-web
- Agent loop with tool execution
- Session management
- Workflow system
- MCP (Model Context Protocol) integration
- 863 passing tests

[0.2.0]: https://github.com/bigduu/Bamboo-agent/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/bigduu/Bamboo-agent/releases/tag/v0.1.2
