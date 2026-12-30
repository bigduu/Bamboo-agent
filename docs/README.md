# Docs index

New here? Start at [`guides/GETTING_STARTED.md`](guides/GETTING_STARTED.md).
See how the pieces work together in [Bamboo architecture](architecture.md) or [班布架构](architecture.zh-CN.md).

## User guides

Task-oriented, kept current with the shipped codebase.

| Doc | What it covers |
|---|---|
| [`guides/GETTING_STARTED.md`](guides/GETTING_STARTED.md) | Install, configure a provider, run your first turn three ways (CLI/HTTP/SDK). |
| [`product-manual.md`](product-manual.md) | Binary-embedded, version-bound offline Skill for configuration, memory, hooks and safe troubleshooting. |
| [`config-reference.md`](config-reference.md) | Every `config.json` key, the sibling config files (`connect.json`, `schedules.json`, `model_limits.json`), every `BAMBOO_*` env var, the secret-masking contract, encryption at rest, and corrupt-config recovery. |
| [`lifecycle-hooks.md`](lifecycle-hooks.md) | Configure command or external multi-language script lifecycle handlers, event payloads, decisions, runtime selection, and practical examples. |
| [`guides/CONNECT.md`](guides/CONNECT.md) | Set up Magpie or migrate an existing Telegram or Feishu/Lark bridge. |
| [`guides/PLUGINS.md`](guides/PLUGINS.md) | Install/update/remove plugins, and the three-layer URL trust model. |
| [`guides/DEPLOY.md`](guides/DEPLOY.md) | Run `bamboo serve` long-lived: bare binary, systemd, Docker, reverse proxy, backups. |
| [`guides/OPENTELEMETRY.md`](guides/OPENTELEMETRY.md) | Opt-in, content-free runtime traces: local OTLP collector, privacy allowlist, bounded failure behavior and Rust context propagation. |
| [`guides/API.md`](guides/API.md) | HTTP/SSE API reference. |
| [`guides/SUPERVISOR_TASK_CLI.md`](guides/SUPERVISOR_TASK_CLI.md) | Thin local Supervisor/Root task client: real run IDs, JSON status, bounded events and fenced stop. |
| [Changelog](../CHANGELOG.md) | Release history and how to track changes between nightlies. |
| [`architecture-crates.md`](architecture-crates.md) | The Cargo workspace's crate layers and dependency direction — useful when extending Bamboo itself, not just using it. |
| [`claude-code-executor.md`](claude-code-executor.md) | Protocol reference for driving the `claude` CLI as a sub-agent executor (`subagents.executor = "claude_code"` in the [config reference](config-reference.md#sub-agents--external-cli-executors)). |
| [`codex-executor.md`](codex-executor.md) | Configure the four Codex authentication/billing modes, isolated `CODEX_HOME`, custom providers, and the recommended parent-routed per-run token mode. |
| [Browser network permissions](../browser-runtime/README.md#browser-network-permissions) | Which browser requests domain rules cover and what page scripts can send. |
| [`security/KNOWN_VULNERABILITIES.md`](security/KNOWN_VULNERABILITIES.md) | Tracked `cargo audit` advisories and their resolution status. |
| [`../examples/`](../examples/) | Compiling, runnable code — quickstart, streaming real event types, a custom tool, resuming a session, the `ExecuteRequest` escape hatch, connecting an MCP server, and a standalone public-protocol ToolEvent recorder plugin. Built in CI, so they can't silently drift from the real API. |

## Evaluation evidence

- [`evaluations/retrieval-window-rollout-v1.md`](evaluations/retrieval-window-rollout-v1.md)
  records the privacy-safe paired aggregate evidence and explicit default-strategy
  decision for retrieval-window context management. It is reproducible from the
  versioned fixture with the `bamboo-analytics` `retrieval_rollout_report` example.

## Remote sub-agents

- [Swarm pairing](../crates/app/bamboo-server/src/pairing/mod.rs) and [scoped worker policy](../src/broker_agent/paired.rs)
- [Host Child execution](../crates/engine/bamboo-engine/src/external_agents/local_task.rs) and [Actor adapter](../crates/engine/bamboo-engine/src/external_agents/actor_adapter.rs)
- [Worker provisioning](../crates/infra/bamboo-subagent/src/provision.rs) and [discovery](../crates/infra/bamboo-subagent/src/discovery.rs)
- [Broker protocol](../crates/app/bamboo-broker/src/proto.rs) and [server](../crates/app/bamboo-broker/src/server.rs)
- [Delegation](../crates/app/bamboo-server-tools/src/deploy_agent.rs), [mailbox requests](../crates/app/bamboo-server-tools/src/ask_agent.rs), and [request tests](../crates/app/bamboo-server-tools/tests/ask_agent_tool.rs)
- [Fixed remote Worker acceptance tests](../tests/actor_dispatch/remote_broker_activation.rs) and [delivery tracker](https://github.com/bigduu/Bamboo-agent/issues/791)

### Pair a Worker on the LAN

1. Open **Settings → Clusters** locally on the Host and the Worker. Use a
   trusted private IPv4 network with direct TCP access to the Host. Select an
   interface and create an invitation on the Host. The SSH deployment flow
   and its saved inventory stay separate.
2. Paste the full link in the Worker’s Join field, or enable discovery on the
   Host, select it in the nearby list and enter its fingerprint separately.
   Discovery uses mDNS. Neither flow needs a public directory.
3. Select a clean, dedicated Git checkout and a permission mode. The commit,
   file contents and workspace-relative path must match the Host at execution.
   The Worker uses its own SubAgent model or its chat default. Tool access runs
   under the local OS account. Only join a trusted Host, which handles
   interactive approvals and receives task output.
4. Type the six digits from the Worker on the Host. A wrong code consumes the
   invitation. Each link lasts five minutes and admits one Worker. Wait for
   online status before dispatching.
5. In a non-project chat at the matching checkout, ask for simultaneous tasks
   on `swarm-01` and `swarm-02`. Match the Workers’ selected permission modes.
   Inspect placement and verify each Child's result. The Host offers four roles
   through `swarm-04`, a single slot per Worker and 16 enrollments per session.

Cancel closes the invitation. Revoke removes one member. Leave shuts down the
Worker. Stop ends the cluster. A Host session lasts up to 24 hours and ends on
restart. Revoke disconnected devices before reusing their labels. A previously
paired role stays reserved until restart to prevent a fallback to local execution.

## Historical references

- The [original remote designs](https://github.com/bigduu/Bamboo-agent/tree/cf923ce5642a88e54caf10dbdae4132371e0f734/docs/design) cover the architecture, Actor plan, and mailbox broker.
- The [legacy crate migration guide](https://github.com/bigduu/Bamboo-agent/blob/4fa94995c391bf8d61751c523fe04047e80d6021/docs/guides/MIGRATION_GUIDE.md) describes the transition from `agent-*` crates. See [Cargo.toml](../Cargo.toml) for current workspace paths.
- The [Lotus Next browser demo](https://github.com/bigduu/lotus-next/blob/a5c95b590c8ae05dc9b1e882a4cc276035b00400/docs/demos/README.md#earlier-live-host-recording) shows how to create and select a project on a live Bamboo host.

## Runtime source and tests

Current provider registration and live reload are defined by the [registry implementation](../crates/infra/bamboo-llm/src/provider_registry.rs) and [config application tests](../crates/app/bamboo-server/src/app_state/config_application_tests.rs). Track unfinished behavior in the owning Issue with executable acceptance criteria.

- Provider and model selection start with [ProviderModelRef](../crates/core/bamboo-domain/src/provider_model_ref.rs) and the [provider registry](../crates/infra/bamboo-llm/src/provider_registry.rs).
- The [prompt envelope](../crates/engine/bamboo-engine/src/runtime/runner/session_setup/prompt_envelope.rs) defines stable instructions and dynamic context.
- The [Rust agent builder](../crates/app/bamboo-sdk/src/agent/builder.rs) exposes the SDK. The [Edit tool](../crates/engine/bamboo-tools/src/tools/edit.rs) defines patch matching. The whitespace-only fallback is tracked in [#3586](https://github.com/bigduu/Bamboo-agent/issues/3586).
- [Actor projection](../crates/infra/bamboo-storage/src/v2/actor_snapshot.rs) and [conversation-generation tests](../crates/infra/bamboo-storage/src/v2/conversation_generation_tests.rs) cover observable placement and fenced writes.

  The Host-owner v2 Actor view can retain independently proved Main topology
  when a regular Root `runtime.json` exceeds the existing per-file read limit.
  The frozen v2 JSON shape stays unchanged for strict clients. Bounded
  `Bamboo-Actor-Runtime-*` headers report `status=unavailable`, the URL-form-encoded
  source actor, `reason=source_file_limit`, `file-limit` and `observed-bytes`.
  This completeness observation is bound into the opaque snapshot ID and is
  also sent on 304 responses. The unread runtime pair is not current:
  logical state, activation, placement and local-task claims are null
  throughout that Root's subtree, including a selected Child-only response.
  This also supports owner-only tree refresh notifications, not runtime grants.
  Root full and runtime saves, Task commits, history clears and model-context
  checkpoints advance the tree cursor when the default runtime limit is crossed
  in either direction. A single Task commit rechecks its preconditions under
  the shared transaction lock only when the availability would change.
  Private size changes that stay on the same side of the ceiling are not events.
  Main/proof/revocation, known-source lineage and other budget/error checks remain
  mandatory. V1 and LiveActor views remain strict. No source is repaired or
  rewritten, and normal v2 wire bodies/identities are unchanged.
- [Root tool authority](../crates/core/bamboo-domain/src/session/tool_authority.rs) and [Ultra Skill tests](../crates/app/bamboo-server/src/skill_runtime_ultra_tests.rs) define ordinary Standard and Ultra eligibility.
- [Host HTTP tests](../crates/app/bamboo-server/tests/) and [Work service tests](../crates/infra/bamboo-tickets/tests/) cover runtime admission and owner controls.

- See the [WebSocket wire types](../crates/app/bamboo-server/src/handlers/agent/ws_v2/envelope.rs), [WebSocket tests](../crates/app/bamboo-server/tests/ws_v2_live.rs) and [Ledger API](../crates/app/bamboo-server/src/handlers/agent/ledger/mod.rs). [Manual PEM renewal](./config-reference.md#server) reloads the configured pair without restarting the listener; automatic issuance remains tracked in [#3578](https://github.com/bigduu/Bamboo-agent/issues/3578). [Ledger change notifications](./guides/API.md#ledger-change-notifications) use the account SSE stream.
- [Credential migration](../crates/infra/bamboo-config/src/credential_migration.rs) implements configuration storage transactions. The first master-key implementation slice is [#1569](https://github.com/bigduu/Bamboo-agent/issues/1569), with the full migration tracked in [#1552](https://github.com/bigduu/Bamboo-agent/issues/1552).
- [Orchestration](../crates/engine/bamboo-orchestration/src/) and the [Ready Work scheduler integration suite](../crates/app/bamboo-server/tests/ready_work_scheduler.rs) define owner and patrol behavior.

- [Browser storage admission and reset](../crates/app/bamboo-server/src/browser/storage.rs), [profile lifecycle](../crates/app/bamboo-server/src/browser/profile.rs) and [shared runtime tests](../crates/app/bamboo-server/src/browser/shared_manager_tests.rs) define persistent and clean modes. Follow-ups are [macOS full-volume recovery #3590](https://github.com/bigduu/Bamboo-agent/issues/3590), [Windows #3591](https://github.com/bigduu/Bamboo-agent/issues/3591) and [Linux #3592](https://github.com/bigduu/Bamboo-agent/issues/3592).
- [Run output](../crates/app/bamboo-server/src/handlers/agent/run_output.rs) defines the bounded Native receipt. Protocol mapping is tracked in [#1533](https://github.com/bigduu/Bamboo-agent/issues/1533) and [#1536](https://github.com/bigduu/Bamboo-agent/issues/1536). Activated-idle conversation reset is [#2152](https://github.com/bigduu/Bamboo-agent/issues/2152).
- [Magpie](https://github.com/bigduu/Magpie/tree/main/src/platforms/feishu) owns the standalone Feishu adapter. Its open issues track the deferred connector capabilities.
