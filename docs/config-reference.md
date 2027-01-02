# Configuration reference

Everything Bamboo reads from `${data_dir}/config.json` (`data_dir` defaults to
`${HOME}/.bamboo`, override with `BAMBOO_DATA_DIR` or `--data-dir`), plus the
handful of sibling files and environment variables that participate in
configuration.

Prefer not to hand-edit JSON? `bamboo init` writes a starter config,
`bamboo config set <dotted.key> <value>` changes one value at a time (secret
keys are encrypted automatically — see [Secrets](#secrets-and-masking) below),
and `bamboo config [--show-secrets]` prints the resolved config. This document
is for when you need to know exactly what a key does or edit the file by hand.

Setup confirmations (`bamboo init` and secret-aware `bamboo config set`) use the
fixed indicator `[redacted]`, including `config set --dry-run`. They reveal no
credential prefix, suffix or length. Non-secret settings still show their values.
A dry run validates the input without writing configuration or credentials.
This output policy does not hide secrets supplied in command-line arguments from
shell history or process inspection; prefer the interactive prompt when possible.

For a field with a runtime override, Bamboo starts with the built-in default,
loads the saved setting, and applies the documented environment and command
options. Provider selection, model admission, and path precedence are covered
below. [Choosing a provider and model](#choosing-a-provider-and-model).

Source of truth for every struct below: `crates/infra/bamboo-config/src/config.rs`
(`pub struct Config`, around line 1069) unless noted otherwise. Struct field
lists here are derived directly from that code — if the two disagree, the code
wins; please file an issue.

- [Top-level shape](#top-level-shape)
- [Providers](#providers)
- [Server](#server)
- [Tools, skills, hooks](#tools-skills-hooks)
- [LLM stream timeouts](#llm-stream-timeouts)
- [Context management](#context-management)
- [Memory / auto-dream / gardener](#memory--auto-dream--gardener)
- [Sub-agents + external CLI executors](#sub-agents--external-cli-executors)
- [MCP servers](#mcp-servers)
- [Notifications](#notifications)
- [`connect` — the IM bridge](#connect--the-im-bridge)
- [`plugin_trust`](#plugin_trust)
- [Keyword masking](#keyword-masking)
- [Permissions](#permissions)
- [Model limits (`model_limits.json`)](#model-limits-model_limitsjson)
- [Schedules (`schedules.json`)](#schedules-schedulesjson)
- [Environment variables](#environment-variables)
- [Secrets and masking](#secrets-and-masking)
- [Encryption at rest](#encryption-at-rest)
- [Corrupt-config recovery](#corrupt-config-recovery)

## Top-level shape

```json
{
  "provider": "anthropic",
  "providers": { "anthropic": { "api_key": "sk-ant-...", "model": "claude-sonnet-4-6" } },
  "server": { "port": 9562, "bind": "127.0.0.1" }
}
```

Every top-level key is optional (`#[serde(default)]`) — a config with only
`provider`/`providers` is valid; every field below silently falls back to its
default. The full field list of `Config`:

| Field | Type | Notes |
|---|---|---|
| `http_proxy` / `https_proxy` | `String` | Outbound proxy URLs for provider HTTP calls. |
| `proxy_auth_credential_ref` | `Option<String>` | Stable reference to isolated proxy credentials (normally `proxy.default.auth`); no proxy plaintext, ciphertext, or mask is stored in ordinary config. |
| `provider` | `String` | Default provider name. Default `"anthropic"`. |
| `defaults` | `Option<DefaultsConfig>` | Per-role model routing (`chat`/`fast`/`vision`/`planning`/...). Primary chat routing uses `features.provider_model_ref`; explicit ViewImage Vision targets are honored independently. |
| `providers` | `ProviderConfigs` | Legacy single-instance-per-type provider configs. See [Providers](#providers). |
| `provider_instances` | `HashMap<String, ProviderInstanceConfig>` | Authoritative provider configs, keyed by a stable routing id (e.g. two Anthropic keys under different labels). Runtime construction, model resolution, model discovery and child-agent credential scoping read these entries directly. |
| `default_provider_instance` | `Option<String>` | Which enabled `provider_instances` entry is the default. A missing id is accepted only as a temporary hybrid reference to a real legacy provider stanza. |
| `server` | `ServerConfig` | HTTP bind/port/TLS. See [Server](#server). |
| `keyword_masking` | `KeywordMaskingConfig` | Outbound-body secret scrubbing. See [Keyword masking](#keyword-masking). |
| `anthropic_model_mapping` / `gemini_model_mapping` | `{ mappings: HashMap<String,String> }` | Alias an OpenAI-shaped model id (e.g. `"gemini-pro"`) to the real upstream model id for that provider's compat endpoint. |
| `hooks` | `HooksConfig` | Request preflight hooks; today just `image_fallback` (text-only-model image handling). |
| `tools` | `ToolsConfig` | `{ disabled: Vec<String> }` — tool names omitted from every session's schema globally. |
| `skills` | `SkillsConfig` | `{ disabled: Vec<String> }` — skill ids excluded from selection/loading globally. |
| `env_vars` | `Vec<EnvVarEntry>` | User-managed env vars injected into `Bash`-tool child processes. `secret: true` entries persist only stable `credential_ref`/`configured` metadata; their values live in the isolated credential store and are returned masked by the API. |
| `default_work_area` | `Option<DefaultWorkAreaConfig>` | `{ path: Option<String> }` — default workspace when a session has none set. |
| `access_control` | `Option<AccessControlConfig>` | Password gate for the HTTP API/UI (`password_enabled`, hashed+salted). |
| `features` | `FeatureFlags` | Runtime feature settings. New profiles enable manual Work recording and dispatch with one concurrent Work. `final_evidence_check` enables the single final-answer check described below. |
| `stream_timeout` | `StreamTimeoutConfig` | Independent transport, first-semantic, and midstream-semantic watchdog deadlines. See below. |
| `context_management` | `ContextManagementConfig` | Defaults to the exact-history retrieval window. Conversation summaries and prose-only message summaries are also available. |
| `memory` | `Option<MemoryConfig>` | Memory/auto-dream/gardener settings. See below. |
| `subagents` | `SubagentsConfig` | Sub-agent execution + the `claude_code` executor. See below. |
| `cluster_fabric` | `ClusterFabricConfig` | Operator-managed remote nodes for deploying `broker-agent` workers over SSH; empty by default. SSH secrets encrypted at rest. |
| `mcp` (on-disk key `mcpServers`) | `McpConfig` | External tool servers. See [MCP servers](#mcp-servers). |
| `notifications` | `NotificationsConfig` | Desktop/ntfy/Bark delivery channels. See below. |
| `connect` | `ConnectConfig` | **Not actually stored here** — see [connect](#connect--the-im-bridge). |
| `plugin_trust` | `PluginTrustConfig` | Plugin install trust policy. See below. |
| `extra` | `BTreeMap<String, Value>` | Catch-all flatten for keys not (yet) promoted to a typed field — `permissions`, `externalAgents`, `subagentRouting`, setup-wizard state, etc. live here. Round-trips losslessly even for fields this version of Bamboo doesn't know about. |

Manually dispatched Work uses the configured run budget. Automatic dispatch
requires a separate owner policy.

Env variable writes use the dedicated revisioned `/bamboo/env-vars` API. Its
`revision` is the env-domain CAS revision stored in the credential envelope;
every semantic env change (including metadata, public values, ordering, and
deletes) advances it once, while a true no-op keeps it and emits no change
event. `config.json` participates in the same recoverable manifest transaction
and is hash-CAS protected. Secret
inputs use three states: omitted `value` keeps an existing secret, `value: ""`
explicitly clears it, and a non-empty value replaces it. Masks and client-sent
`credential_ref`/`configured`/`value_encrypted` fields are rejected. Existing
Lotus builds do not yet send this revision or omit `value` for metadata-only
edits; updating that client contract is deferred to the Lotus follow-up and is
not part of Bamboo Issue #597.

## Providers

New provider instances use OpenAI (including compatible endpoints), Anthropic
or Gemini. Existing Bodhi gateway configurations remain readable and editable.

### Choosing a provider and model

| Protocol served by the endpoint | `--provider` for the built-in account | Process environment | Built-in base URL | Suggested model from `bamboo init` with the built-in endpoint |
|---|---|---|---|---|
| OpenAI-compatible | `openai` | `BAMBOO_OPENAI_API_KEY`, `BAMBOO_OPENAI_BASE_URL`, `BAMBOO_OPENAI_MODEL` | `https://api.openai.com/v1` | `gpt-6.3-astra` |
| Anthropic Messages | `anthropic` | `BAMBOO_ANTHROPIC_API_KEY`, `BAMBOO_ANTHROPIC_BASE_URL`, `BAMBOO_ANTHROPIC_MODEL` | `https://api.anthropic.com/v1` | `claude-sonnet-4-6` |
| Gemini | `gemini` | `BAMBOO_GEMINI_API_KEY`, `BAMBOO_GEMINI_BASE_URL`, `BAMBOO_GEMINI_MODEL` | `https://generativelanguage.googleapis.com/v1beta` | `gemini-2.0-flash-exp` |
| Existing Bodhi proxy | Configured instance ID | Configure the existing account in provider settings | `http://localhost:8080` | Configured model, with `target_provider` selecting the upstream protocol |

The protocol follows the API that the gateway serves. For example, a gateway
serving a Gemini model via OpenAI Chat Completions uses the `openai` row.
For the native protocols, use the API base path through its version segment,
such as `/v1` or `/v1beta`. For Bodhi, use the proxy server's root URL and
set `target_provider` on the instance. Use the model ID accepted by the gateway.
The base URL must be an absolute HTTP(S) URL without user info, query
parameters, or fragments. Supply the credential through the API key setting.

| Setting | Saved configuration | Environment | Command line |
|---|---|---|---|
| Data directory | Holds Bamboo settings and sessions. The default is `~/.bamboo`. | `BAMBOO_DATA_DIR` | `--data-dir` wins. `--config PATH` supplies a containing directory when the environment variable is unset. |
| Default provider | `default_provider_instance` (legacy `provider`, which defaults to `anthropic`) | `BAMBOO_PROVIDER` selects the runtime default account. | `bamboo -p ... --provider ID`, or `-m ID:MODEL` for that run. `bamboo init --provider TYPE` saves a built-in provider. |
| API endpoint | `provider_instances.<id>.base_url` | The matching `*_BASE_URL` overrides the built-in account. | `bamboo init --base-url URL` saves the address. A one-shot run reads it from the account or runtime environment. |
| Default model | `provider_instances.<id>.model`. With model references enabled, `defaults.chat` sets the chat role. | The matching `*_MODEL` supplies the built-in account's default model. | `bamboo -p ... --provider ID` uses that account's model. `-m ID:MODEL` pins an admitted model. `bamboo init --model MODEL` saves the model. |
| API key | Encrypted credential store with a reference in provider settings. | The matching `*_API_KEY` supplies a runtime credential. | `bamboo init` prompts for a key. The existing `--api-key` argument also saves it. |
| Model limits | Set model-specific context and output limits in `model_limits.json`. See [Model limits](#model-limits-model_limitsjson) for the fallback and precedence. | | |

A new custom endpoint needs a model ID. `bamboo init` reuses a saved model when
updating an account. Headless runs without a model selection use the saved
session target on resume, or the configured chat/provider default for a new
session. Keep a custom model in the account's `runtime_models` if that account
uses an explicit list.

Use the process environment for a one-shot or container launch. API keys,
base URLs, and model IDs supplied this way are runtime overrides. A fresh data
directory accepts all three variables without a prewritten configuration. In
an existing instance layout, `*_BASE_URL` and `*_MODEL` apply to the exact
built-in ID that has `api_key_from_env: true`. Named accounts keep their saved
endpoints and models. Use one explicit instance ID per account when storing
multiple gateways. Update a saved model with
`bamboo config set provider_instances.work.model your-model-id`.
[Copyable setup commands](./guides/GETTING_STARTED.md#use-a-custom-gateway).

Built-in compression on a custom OpenAI Chat Completions gateway uses
`max_tokens` for its summary allowance and leaves reasoning to the gateway when
the effort and request controls are unset. This lets a gateway return summary
text even when it always generates reasoning. Explicit Task Summary or Fast
effort and request body controls still apply to the selected route.

For automatic compression, set `summary_reasoning` on the provider instance
that serves the selected model. Keys are exact model IDs on that instance.

```json
{
  "summary_reasoning": {
    "deep-model": { "mode": "required", "minimum": "high" },
    "basic-model": { "mode": "unsupported" }
  }
}
```

With `required`, Bamboo uses the higher of the enabled provider default and
the declared minimum. If neither supplies an enabled level, it leaves the
parameter unset. `unsupported` omits the automatic effort. `optional` and
unknown capabilities keep the provider default. Explicit request or role
choices take precedence, including on a Fast or Chat fallback. This setting
does not change the model or retry rejected requests.

On upgrade, Bamboo removes GitHub Copilot instances and clears a default provider
instance that selected one of them. References to those instances remain in
saved model preferences and session history. Choose a supported provider and
model in Settings to repair the affected preferences. Bamboo leaves old OAuth
cache files and stored credentials on disk and no longer reads them for login.

`provider_instances` is the durable and runtime authority. The legacy
single-instance `provider` / `providers` shape remains accepted as a
serde/migration compatibility input, most importantly so older installations
can be materialized into provider instances safely on cold start:

```json
{
  "provider": "anthropic",
  "providers": {
    "anthropic": { "api_key": "sk-ant-...", "model": "claude-sonnet-4-6" }
  }
}
```

The general provider stanzas (`OpenAIConfig`, `AnthropicConfig` and
`GeminiConfig` in `config.rs`) use fields such as
`api_key` (write-only; persisted as `api_key_encrypted`, never re-emitted
plaintext by `GET`), `base_url` (override the upstream endpoint — self-hosted
proxies, Azure-style deployments, etc.), `model`, `fast_model`, `vision_model`,
`reasoning_effort`, `responses_only_models: Vec<String>` (force these models
onto the OpenAI Responses API path), `request_overrides` (provider-specific
per-endpoint HTTP header/body tweaks), and an `extra` flatten for
forward-compat fields. `AnthropicConfig` adds `max_tokens` and
`thinking_replay_always` (needed by some Anthropic-compatible upstreams, e.g.
GLM's `/anthropic` endpoint). Existing Bodhi gateway configurations use
`target_provider` to select `openai`, `anthropic` or `gemini`.

OpenAI provider **instances** can set `openai_wire_protocol` to
`chat_completions` or `responses` to pin the upstream endpoint regardless
of the model alias. A pinned instance does not switch protocols on rejection
or follow inference redirects. Use the final base URL for hosted endpoints
that return redirects. Model catalog discovery keeps its prior behavior.
With the field omitted or set to `legacy`, Bamboo routes `gpt-6.3-astra` and
models matching `responses_only_models` directly to Responses. Other model
IDs keep the Chat-to-Responses compatibility fallback.
Omitting the field from an existing instance settings update preserves its
pin; set `legacy` explicitly to opt out and reactivate the saved model patterns. To use the same alias on both
wire protocols, configure two instances and choose the desired instance in
the Session/model role binding.

Hosts that advertise `providers.openai_wire_protocol.v1` in the
`GET /api/v1/bootstrap` capabilities list honor these per-instance pins.
Without that capability, clients should show support as unconfirmed.
Some older Hosts return the saved field even when they ignore it for routing.

When upgrading an existing OpenAI instance, check which endpoints its models
use before changing it. A pin applies to every model on that instance, including
requests from saved sessions that still reference its ID.

- For a Chat Completions-only instance, select `chat_completions`. For a
  Responses-only instance, select `responses`. Neither pin uses saved patterns.
- For a mixed instance, keep the original in `legacy` while moving bindings to
  separate pinned instances. Admit the required models on each destination.
  Move saved sessions individually if they should use a new instance.
- With explicit model references enabled, check `defaults.chat`, `defaults.fast`
  and `defaults.task_summary` separately. For example, bind chat to
  `main-api` and task summary to `summary-api` with the same model ID.
  Verify both selections before retiring the original instance. To resume
  pattern-based routing on a pinned instance, select `legacy` and check the
  saved patterns before saving.

The `bamboo_llm::openai_cache` debug target reports one observation per
completed OpenAI stream. Group by `protocol` to compare Chat Completions
and Responses. If a legacy Chat request switches to Responses, only the
completed Responses stream contributes a sample.

`input_tokens` is the full prompt count (`prompt_tokens` for Chat).
`cache_hit_rate` divides `cache_read_input_tokens` by that count without
adding writes. A reported zero read count gives a zero rate for a positive
prompt size. The rate is absent when either count is missing, the prompt is
empty, or reads exceed the prompt size.

For an existing built-in OpenAI account, select `gpt-6.3-astra` in Settings
or use the command matching the account's saved location.

| Account | Command |
|---|---|
| Provider instance | `bamboo config set provider_instances.openai.model gpt-6.3-astra` |
| Legacy provider | `bamboo config set providers.openai.model gpt-6.3-astra` |

Update `defaults.chat` as well if it selects the chat model. Use Responses
for [Astra tool calls](https://developers.openai.com/api/docs/guides/deployment-checklist).
Run `bamboo doctor` to check the effective model.

Astra supports [reasoning efforts](https://developers.openai.com/api/docs/guides/reasoning#reasoning-effort)
of `low`, `medium`, `high`, `xhigh` and `max`. Bamboo uses `low` for draft
completion, side chat and session category suggestions on Astra. If you
explicitly selected `none` for chat, change it to `low`. For custom request
overrides, follow the [OpenAI migration guide](https://developers.openai.com/api/docs/guides/latest-model#gpt-6.3-astra-migration-quickstart)
to remove Pro mode and replace `ultrafast` with `fast` or omit the tier.

The Anthropic, OpenAI and Gemini compatible inference endpoints forward
end-to-end HTTP headers in both directions for JSON and streaming calls.
Custom fields such as `Provider-Route` and `X-LiteLLM-Session-ID` work with
any header prefix, including repeated values. Supported browser origins can
read the forwarded response headers. A retry replaces the headers from its
previous attempt.

Provider-configured request fields and Bamboo-owned response fields take
precedence on a name collision. `Anthropic-Beta` combines provider and caller
flags. Authentication, connection, body framing, browser security and Bamboo
control headers belong to their respective HTTP boundaries. A cross-origin
redirect ends an upstream request carrying forwarded client headers.

A Provider can use `{session_affinity}` in a structured `format` header
override. The value is a domain-separated hash of the Bamboo session ID. It is
stable across turns and retries, and distinct for different sessions. Bamboo
omits the configured value on calls that have no session, including model
discovery. Other header overrides keep their normal precedence.

In the Provider's **Advanced Request Overrides (JSON)** editor, merge this
example into the existing overrides. In file configuration, use the same
object as the Provider's `request_overrides` value.

```json
{
  "endpoints": {
    "messages": {
      "headers": {
        "X-Session-Id": { "type": "format", "template": "{session_affinity}" }
      }
    }
  }
}
```

Choose the header name accepted by your gateway. Use `common.headers` for all
generation endpoints or an endpoint or model rule for a narrower scope. This
sends a routing hint the gateway can use for cache affinity.

The agent can close a reasoning-only stream when its text repeats in a sustained
cycle. This uses the normalized reasoning stream across providers.
The [model limits](#model-limits-model_limitsjson) determine the output cap for
Messages, Chat Completions, Responses and Gemini. An interrupted attempt can
resume from confirmed tool results when the request allows recovery. The
recovery request count is bounded, and an explicit
`run_budget.max_total_tokens` applies to recovery. The
`thinking_replay_always` option controls history replay independently.

On compatible Messages routes, automatic agent requests for DeepSeek V4 and
`deepseek-flash` send adaptive thinking with Bamboo's default `medium` effort
when the request and provider leave effort unset. Explicit effort and reasoning
body patches keep priority.

Before sending a Messages request, Bamboo discards the retired
`thinking.budget_tokens` and `thinking_budget` fields that a saved body patch
may supply. If such a patch removed the selected tier, Bamboo restores it as
`output_config.effort`. When a retired budget came with an enabled thinking
block, Bamboo uses the selected or explicit effort to choose the modern mode.
If there is no effort, Bamboo omits that block so the model can use its default.

For GPT-5.6+ OpenAI Responses requests from the agent loop, Bamboo derives a
stable, session-scoped `prompt_cache_key` as a domain-separated SHA-256 hash.
The raw session identifier is never serialized into the provider request, and
non-agent requests do not receive a generated key. The key is only a cache
affinity hint that can improve routing to a matching prefix; it does not
guarantee a cache hit. `request_overrides` body patches run afterward, so an
operator may replace the generated key or remove `prompt_cache_key` entirely.

The server idempotently materializes a usable selected legacy provider into
`provider_instances` when it opens the modular configuration. Built-in provider
type names become stable instance ids (`openai`, `anthropic`, and so on), the
selected id becomes `default_provider_instance`, and provider-specific fields
such as Anthropic `max_tokens` and `thinking_replay_always` and the Bodhi gateway's
`target_provider` are retained. Migration reuses existing credential references
and keeps plaintext out of `providers.json`.
Migration commits use the provider-section revision and the configuration
facade's recoverable transaction protocol. Reopening an already migrated
configuration is a byte/revision no-op. If the provider or credential authority
is degraded, a legacy reconciliation is pending, or the exact base revision has
changed, migration does not overwrite that state; startup retains the readable
last-known-good/hybrid view and retries on a later safe open.

For one or more provider accounts, the canonical shape is:

```json
{
  "default_provider_instance": "work",
  "provider_instances": {
    "work": { "provider_type": "anthropic", "api_key": "sk-ant-work-...", "model": "claude-sonnet-4-6" },
    "personal": { "provider_type": "anthropic", "api_key": "sk-ant-personal-...", "enabled": true }
  }
}
```

`provider_instances` entries have the same field set as the legacy stanzas
plus `provider_type` (OpenAI, Anthropic, Gemini, or an existing Bodhi instance) and `enabled` (default
`true`). An explicit instance id always wins over a same-named legacy alias,
including when that instance is disabled or invalid; Bamboo never silently
resurrects the stale alias. A temporary hybrid may keep a legacy default id
only when a real stanza with that id still exists. Other instance-native paths
do not re-project instances into global legacy slots.

Upgrading removes Copilot instances from provider settings and leaves their
saved model references available for repair. If Copilot was the default,
select a configured provider explicitly. Former instance IDs that match
built-in provider aliases stay reserved so saved references cannot route to a
different account.

`BAMBOO_PROVIDER` may select an exact instance id. A built-in type value selects
the lexicographically first enabled instance of that type, making multi-account
startup deterministic. `BAMBOO_OPENAI_API_KEY`,
`BAMBOO_ANTHROPIC_API_KEY`, and `BAMBOO_GEMINI_API_KEY` hydrate only instances
marked for the standard environment override; they do not recreate legacy
slots. Legacy-materialized instances keep that binding so the historical
precedence remains stable: a present environment key wins, while a migrated
credential reference remains the fallback after the variable is removed. The
persisted marker records only the binding, never the secret. An environment-only
instance with no stored fallback reports `configured: false` and
`source: "environment"` whenever the variable is absent.

Use the revisioned `GET/PUT /v1/bamboo/config/provider-settings` contract or the
provider-instance CRUD endpoints for settings, and
`POST /v1/bamboo/provider-catalog/fetch-models` for live model discovery. The
legacy `GET/POST /v1/bamboo/settings/provider` and
`POST /v1/bamboo/settings/provider/models` routes are no longer registered;
older clients receive `404` and must migrate to the canonical contracts. This
HTTP retirement does not remove the on-disk compatibility input described
above.

### Local Magpie provider setup

The staged Magpie integration can register a dedicated provider and, if
explicitly asked, replace the Host's configured default chat model. It uses the
same revision and credential transaction as Bamboo provider settings, but never
replaces the provider section supplied by another caller.

These settings routes are for a **direct local request to a selected Bamboo
Host** and are intended for explicit manual changes only. They reject forwarded
and cross-origin requests. On an open Host, direct loopback is allowed but is
not a credential or an identity check. On a protected Host, these routes require
a verified Bamboo access cookie or device token even when ordinary local settings
access bypasses authentication. A Magpie inference key never authenticates a
Bamboo settings request. The gateway must be a literal loopback origin with an
explicit port. Owned provider traffic goes directly to that local endpoint,
without configured/system proxies or HTTP redirects. Do not use these routes
for unattended setup: the origin and
revision cannot identify a specific Host after a restart or port reuse.

#### Connect

Read the `revision` from `GET /api/v1/bamboo/config/provider-settings`, then
`POST /api/v1/bamboo/settings/magpie/connect`:

```json
{
  "expected_revision": 12,
  "gateway_origin": "http://127.0.0.1:3425",
  "protocol": "responses",
  "routing": "reported_native",
  "model": "vendor/model-name",
  "gateway_key": "<Magpie inference key, required only for a new instance>",
  "use_for_chat": true
}
```

- The supported settings plans are `chat` (Chat Completions), `responses`,
  `anthropic` (Messages), and `gemini` (GenerateContent). OpenAI selections
  pin the upstream wire protocol without model-name patterns, redirects, or
  cross-protocol fallback. The same alias can be saved as separate Chat and
  Responses instances.
- `routing` is either `reported_native` or `allow_gateway_translation`
  according to the user's selection and Magpie's model catalog. It records the
  client's explicit choice, not an independent verification of Magpie's
  upstream behavior. Bamboo's requested wire protocol does not change.
- For `anthropic`, supply a positive `max_output_tokens` from the catalog or an
  explicit configuration. A missing cap never produces an invented default.
- `use_for_chat` defaults to false. Setting it to true requires an existing
  explicit Bamboo chat model binding and the already-enabled explicit
  provider/model capability. It does not opt into or migrate those settings.
  Other explicitly configured model bindings are unchanged; purposes that
  already inherit chat can follow the new chat default.
- The response supplies `revision`, `provider_instance_id`, and
  `chat_binding` (`bound` or `not_requested`). The ID identifies an immutable
  protocol/model selection: choosing another model creates or reuses another
  instance instead of changing the route of existing session references. A
  repeat selection reuses its instance. An existing credential cannot be
  replaced through this operation.
- Repeating a change with a stale revision is a conflict. Re-read the settings
  and surface the conflict; do not automatically reacquire a chat binding that
  an operator has changed.

#### Disconnect chat

`POST /api/v1/bamboo/settings/magpie/disconnect` with a current
`expected_revision` and the exact `provider_instance_id` from Connect.

The response reports `restored` if the integration still owned the chat
binding, `preserved_operator_change` if it did not, or `not_owned` for an
already released binding. A failed restore leaves the ownership record intact.
The provider and credential are intentionally retained
(`provider_retained: true`, `credential_action: unchanged`,
`may_still_route: true` when enabled) because persisted Sessions or Projects may still
reference them. This operation does **not** revoke a Magpie key or prove the
provider has no references. Retire residual providers separately once their
references have been reviewed.

Provider settings other than the integration-owned instance and, when claimed,
the explicit chat binding are left alone. A model change in Magpie's existing
npm package does not yet call these endpoints automatically.

#### Session usage on a local Magpie gateway

Bamboo automatically sends `X-Magpie-Session` on session-bound inference
through a managed local Magpie provider. Its value is the same opaque hash as
`{session_affinity}` above. Turns, tool continuations and retries in the same
session share one key. Each native child has its own key. Explicit provider or
forwarded session headers take precedence. Model discovery, unscoped tasks
such as title generation, and maintenance jobs receive no automatic key.

For an older manual OpenAI, Anthropic or Gemini connection, Bamboo checks
for a local Magpie gateway before adding a key. The endpoint must use HTTP(S)
on `127.0.0.1` or `[::1]` with an explicit port and a root, `/v1` or
`/v1beta` path. Use the label `Magpie` (case insensitive) or the default
port `3425`. A credential-free `GET /api/hello` must identify Magpie within
two seconds on each eligible call. Automatic attribution uses a direct
connection without redirects. For a different gateway that
accepts the same header, opt in only on the intended Provider instance.
Under **Advanced settings**, add the following request override and save.
If you already use overrides, merge just the header into `common.headers`.
Preserve any existing session header or more specific endpoint rules.

```json
{
  "common": {
    "headers": {
      "X-Magpie-Session": { "type": "format", "template": "{session_affinity}" }
    }
  }
}
```

The selected endpoint can now link requests from the same session, even
when their opening messages change. Two children with identical openings
still get separate keys. This does not establish prompt continuity or a
cache hit. Remove that header and save to withdraw the explicit override.
The local Magpie behavior described above still applies.

In Magpie, filter session usage by **Bamboo**. This works with conversation
recording disabled. When [gateway conversation recording](https://github.com/yetone/magpie/blob/v0.1.6774/docs/subsystems/gateway-sessions.md#local-gateway-conversation-recording)
is enabled, Magpie can also store the content of subsequent requests and
replies, including context and tool results sent to the model. Magpie's
retention and size limits apply. This integration leaves those settings
unchanged and does not import Bamboo's history or backfill past usage.

#### Confirm a Magpie selection in Bamboo (v1)

The Magpie Agent plugin writes a selection to `~/.config/magpie-bamboo/selection.json`
as specified by its descriptor. Bamboo reads this fixed file without editing it.
The first selection requires a local review. A selected Host exposes
`magpie.handoff.v1` in bootstrap. This advertises the protocol, not permission.
Only authorized direct local settings requests are accepted. On a compatible
Lotus build, choosing Magpie as the chat default during that review also
authorizes the Host to follow subsequent model changes. Saving a provider
alone grants no such permission. Existing one-time confirmations stay one-time
until the operator reviews the selection again and enables following.

- `GET /api/v1/bamboo/settings/magpie/handoff` is read-only and not cacheable.
  It reports availability, the Host incarnation, the current provider revision,
  and an existing integration-owned chat binding, if any. A valid selection
  adds its exact model, loopback gateway origin, native protocol list, optional
  reported output cap, and selection digest. `reviewed` reports whether that
  exact selection was already applied. Hosts with `follow_supported: true`
  report whether the current chat binding is `following`. While a new switch
  is eligible for automatic application, `follow_pending` is true and the
  client can refresh the defaults on revision change without prompting.
  An invalid file instead includes
  a redacted `handoff_error` while still allowing release of an active binding.
  It returns no credentials.
- `POST /api/v1/bamboo/settings/magpie/handoff/apply` takes `handoff_digest`,
  `host_incarnation`, `expected_revision`, `protocol` (`chat`, `responses`,
  `anthropic`, or `gemini`), `allow_translation`, and `use_for_chat`.
  On supporting Hosts, include `follow_model: true` only with an explicit
  `use_for_chat: true` confirmation. Omitting it keeps one-time setup.
  Only set `allow_translation` after the operator confirms a route Magpie
  did not advertise as native. Anthropic Messages uses the advertised output
  cap or a positive explicit `max_output_tokens` no greater than that cap.
  Other protocols do not accept a cap override through this transaction.
  An explicit chat binding can be the first model on a fresh Host; Bamboo
  will not silently migrate or replace an existing legacy default.
  If the gateway is protected, supply its optional `gateway_key` directly
  to Bamboo, not Magpie's handoff file. The documented local attribution key
  `magpie-bamboo` is used on first setup if no key was supplied.
- `POST /api/v1/bamboo/settings/magpie/handoff/disconnect` takes the
  `host_incarnation`, `expected_revision`, and exact `provider_instance_id`.
  It releases only the integration-owned chat binding, not saved references
  or credentials. Removal retires the confirmation for that proposal, so
  choosing the same model again can prompt for a fresh review. Switching Magpie
  Off removes its handoff independently;
  it does not initiate a Bamboo settings mutation.

The running Host checks for changes about once a second while following,
including after restart and with the settings page closed. It prefers the
confirmed protocol when native and otherwise selects an advertised native
protocol with the necessary output limit. Each switch updates the chat
preference and the runtime default provider in the same transaction.
The original gateway origin and
port must match. Changing gateways or requiring translation needs a new
review. The Host retains the last working default for missing or invalid files
and leaves manual changes to the chat default or managed provider alone.
Disconnecting ends the authorization and restores the prior defaults
if still owned. Existing session references and other task defaults are retained.

Both explicit and automatic changes check the loopback gateway's `/api/hello`
without redirects, proxies or credentials. This identifies the service without
checking inference access. The Host rechecks the selection and binding inside
the provider transaction. If a manual review becomes stale, reread the
selection and obtain fresh confirmation before retrying.

#### Authenticated Host-bound automation (v1)

This is a distinct opt-in client contract. Do not upgrade a manual request or
fall back to the manual routes if a bound request fails. The operator first
pairs a Bamboo device and selects one literal loopback Host origin and port.
Use that paired device's Bamboo bearer authorization and `X-Device-Id` on
every request. A Magpie gateway key, an access cookie alone, or the usual
localhost convenience access is not a paired-device credential. Browser
origin and forwarded requests are not accepted.

`GET /api/v1/bamboo/settings/magpie/bound` returns only `version: 1`,
`host_incarnation` and `provider_revision`, with `Cache-Control: no-store`.
The opaque incarnation belongs to the running Host and changes when it is
replaced or restarted. It is not a secret or an authorization credential.

`POST /api/v1/bamboo/settings/magpie/bound/connect` and `/bound/disconnect`
accept the corresponding manual request body, including `expected_revision`,
and require `Bamboo-Magpie-Host-Incarnation` from the selected Host's discovery.
The Host verifies the paired device again before committing. A replaced Host
returns HTTP 409 with code `magpie_host_changed`; a stale revision is a separate
conflict. On either conflict, revoked/rotated credentials, or ownership
conflict, stop and show the result to the operator. Do not silently rediscover,
retry, change the selected Host, or submit a manual write. Unbinding still
does not revoke the gateway credential.

## Server

```json
{ "server": { "port": 9562, "bind": "127.0.0.1", "workers": 10 } }
```

`port` (default `9562`), `bind` (default `127.0.0.1`), `static_dir` (serve the
bundled frontend from a custom path), `workers` (Actix worker threads, default
`10`), `tls: Option<TlsConfig>` (`cert_file`/`key_file` PEM paths for manual
TLS termination — no ACME/auto-cert). All overridable per-invocation with
`bamboo serve --port/--bind/--workers`.

When TLS is configured, Bamboo checks those same PEM paths once per second on a
background reader. Replace the certificate chain and its matching private key
with the renewed pair (prefer atomic file replacement). New full TLS handshakes
on the existing HTTP/WSS listener use the pair only after PEM parsing and Rustls
key/certificate matching both succeed. Existing connections remain open; resumed
TLS sessions need not perform a new certificate exchange.

A partial replacement, malformed/mismatched pair, missing file or file above the
1 MiB-per-PEM read ceiling keeps the last accepted identity. Logs report a fixed
rejection reason without PEM contents or key fingerprints; repeated identical
failure reasons are suppressed until the state changes. A subsequent valid pair
recovers automatically. Handshake callbacks only clone the cached identity and
never access the filesystem. Operator-managed PEM symlinks remain supported.

Initial TLS errors still refuse startup rather than falling back to HTTP.
Changing the configured paths/listener still requires normal server
reconfiguration; this mechanism only renews the existing files. It does not
issue certificates, alter client trust validation, or validate that an operator's
certificate names, expiry and trust chain meet each client's requirements.

## Tools, skills, hooks

- `tools.disabled: Vec<String>` — tool names (e.g. `"Bash"`) hidden from every
  session's tool schema, globally. Compare to the SDK's per-agent
  `AgentBuilder::tools([...])`, which scopes selection to one in-process
  `Agent` instead.
- `skills.disabled: Vec<String>` — skill ids excluded from selection/loading
  globally.
- `hooks.image_fallback` — how image parts are handled when the effective
  model/path is text-only (drop, OCR-replace, etc. — see
  `ImageFallbackHookConfig`). `ViewImage` returns a base64 multimodal image by
  default; with this hook enabled in `vision` mode, Bamboo asks the configured
  vision model (or its configured fallback) for a textual description before
  the next model turn.
- `lifecycle_hooks` — config-driven command or external `.js`/`.py`/`.sh`/
  `.ps1`/`.bat` script handlers for session, prompt, tool, compaction, and
  notification events. It lives in `hooks.json`; see the
  [lifecycle hooks guide](lifecycle-hooks.md) for runtime selection, the
  security model, and the input/output contract.

## LLM stream timeouts

```json
{
  "stream_timeout": {
    "transport_idle_timeout_secs": 120,
    "first_semantic_timeout_secs": 600,
    "semantic_idle_timeout_secs": 600
  }
}
```

The three watchdogs measure different signals and apply identically to the
main response stream and auxiliary silent model calls:

| Field | Default | Meaning |
|---|---:|---|
| `transport_idle_timeout_secs` | `120` | Maximum time for the provider call to establish its response stream, and the maximum subsequent gap between successfully received, non-empty response-body chunks. SSE ping/lifecycle events, comment heartbeats, and partial event fragments count even when they contain no token. |
| `first_semantic_timeout_secs` | `600` | Maximum time from request dispatch to the first text, reasoning, or tool-call delta. Transport keepalives do not extend it. |
| `semantic_idle_timeout_secs` | `600` | Maximum semantic-progress gap after output starts. Transport keepalives do not extend it. |

Every value must be between `1` and `86400` seconds. Invalid persisted values
are rejected by config loading; invalid values constructed by an embedding are
replaced with the safe defaults. Timeout errors report the expired phase,
deadline, provider/model identifiers, and last transport/semantic activity,
but never include prompts or raw provider payloads. A stream timeout is not
retried after text, reasoning, or tool-call output has started, because replay
could duplicate externally visible state. A timeout before any semantic output
on the primary response stream is marked retry-safe and may use the agent
loop's existing bounded turn retry policy. Auxiliary model calls are bounded by
the same watchdogs but never replay the containing agent turn.

With an explicit headless run deadline, an eligible ordinary root Chat
request reserves time for one replacement before semantic output. The
Host starts from the smaller of the remaining connector budget and the
remaining run time after the delivery reserve. It subtracts the backoff and
splits the rest between the initial wait and a possible replacement. Each
wait remains bounded by the configured first-semantic limit. The split
requires at least one second per wait. Transport-only heartbeats cannot
extend this clock. A replacement consumes the same single-use allowance as
a private inference disconnect. It never replays prior tool actions.

Anthropic request establishment shares the HTTP retry schedule, with at most
four requests and 60 seconds across a call and its compatibility fallbacks.
`BAMBOO_LLM_MAX_RETRIES=0` permits only the initial request. Numeric and HTTP-date
`Retry-After` hints are respected; a hint beyond the remaining budget stops
automatic retry instead of sending early. The 60-second limit ends when a
successful stream is established; stream consumption uses the watchdogs above.
An Anthropic stream error or timeout cannot restart this bounded request policy.
Only the specifically recognized structured 401 connector database recovery
diagnostic is transient. Other 401s and every 403 remain terminal and report
credentials, permissions or gateway configuration as possible causes. Bamboo
never rotates identities to work around authentication.

On a recognized disconnect, ordinary interactive and headless Chat Completions
runs may retry once before answer text starts. Bamboo discards unpublished
reasoning and indexed client function fragments. Only a successfully
completed stream can dispatch those tools. A direct member of a verified local
Read team is also eligible during its first private inference before Read,
provided Read is the only exposed tool, the command scope belongs to its
parent if present, and no total token budget was set. The same connector
permit, cancellation and deadline checks apply. This does not replay a Read,
a corrective report or a completed assignment. See [upstream retries](guides/upstream-retries.md).

### OpenAI-compatible proxy heartbeats

An OpenAI-compatible proxy should establish the response stream within
`transport_idle_timeout_secs`, then either forward upstream response bytes or
emit an SSE heartbeat more frequently than that deadline. Bamboo treats any
successfully received, non-empty body chunk as transport activity before
parsing SSE, including the standard comment form `: keep-alive\n\n`. These
internal activity markers do not become model output and do not extend either
semantic deadline.

For example, CLIProxyAPI supports periodic streaming heartbeats with:

```yaml
streaming:
  keepalive-seconds: 15
```

CLIProxyAPI documents `0` (disabled) as the default. Operators using that or
another compatible proxy should choose a heartbeat interval safely below the
transport timeout. If a proxy cannot emit heartbeats during long upstream
reasoning gaps, configure `transport_idle_timeout_secs` at least as high as the
intended semantic wait instead; disabling the bounded transport watchdog is
not recommended.

## Context management

`context_management` defaults to the `retrieval_window` strategy with shared trigger/target
ratios of `0.80` and `0.25`. All four strategies calculate their effective token
boundaries from the current model window, output allowance and safety margin;
changing the history representation does not change that maintenance range.
The `message_summary` strategy summarizes historical user and
assistant prose while removing unpinned completed tool exchanges from the next model
context. Both `state_first` and `retrieval_window` keep exact raw
messages in the Session store, remove eligible older complete turns only from
the active provider window, and direct the model to
`session_history_current` when it needs earlier evidence.

Both strategies use the same pressure boundary for exact archival.
Headless acceptance reminders do not request early archival.

```json
{
  "context_management": {
    "strategy": "retrieval_window",
    "trigger_usage_ratio": 0.8,
    "target_usage_ratio": 0.25,
    "retrieval_window": {
      "history_tool_required": true,
      "fallback_strategy": "none"
    }
  }
}
```

| Field | Default | What it does |
|---|---|---|
| `strategy` | `retrieval_window` | `summary` preserves the current summarizer path. `message_summary` summarizes historical user and assistant prose and removes unpinned completed tool exchanges from the active model view. `retrieval_window` enables exact-history archival at the ordinary pre-turn pressure boundary. `state_first` uses the same archive and keeps current intent and recorded task state in the model context. |
| `prune_old_tool_outputs` | `false` | Experimental. For a persistent ordinary Root using `summary`, try shortening older build, test and search results before auto-summarizing. |
| `trigger_usage_ratio` | `0.80` | Shared proactive compression upper bound relative to the smaller of the joint model window and any independent input ceiling. Output and safety headroom can move the effective trigger earlier. |
| `target_usage_ratio` | `0.25` | Shared post-compression target on the same window. The effective target is rounded down to whole percentages and remains below the trigger. Required content must fit; the target is not silently raised. |
| `retrieval_window.adaptive_remaining_rounds` | unset | Opt in to [adaptive evidence retention](guides/GETTING_STARTED.md#try-adaptive-retrieval-windows). Optional evidence yields when the retained footprint reaches the effective compression trigger. |
| `retrieval_window.semantic_recovery` | `false` | [Local MiniLM fallback](guides/GETTING_STARTED.md#recover-a-paraphrased-question-locally) on adaptive lexical misses. Requires the verified offline pack and current-session history read access. |
| `retrieval_window.min_recent_user_turns` | `0` (legacy) | Accepted for compatibility with existing configuration and archive receipts. No value pins recent turns. |
| `retrieval_window.trigger_usage_ratio` | `0.80` (legacy) | Compatibility input only. When the shared field is absent, a stricter legacy value migrates to the common trigger for every strategy. Explicit shared fields take precedence. |
| `retrieval_window.target_usage_ratio` | `0.60` (legacy) | Compatibility input only. The former default adopts the shared `0.25` target; a stricter legacy value is retained as the common target. Historical archive receipts retain their original targets. |
| `retrieval_window.history_tool_required` | `true` | Must remain `true` in this release. Bamboo fails before archival unless the effective callable catalog contains `session_history_current`. |
| `retrieval_window.fallback_strategy` | `none` | `none` fails closed when retrieval archival is unavailable. `summary` explicitly opts into the legacy summarizer fallback. |

State First pairs a current-state card with the current Session's exact history. In Lotus, select **System Settings → System → Context management → Goal and state first** and save. The card includes verified opening and
latest user requests, current keyed constraints, recorded task counts and whether
a user question is pending. An explicit session goal remains available through
the existing goal block. For a standing chat purpose, send `约束[目的] 比较两个版本`;
sending the same key revises it, and `撤销约束[目的]` withdraws it.
An ordinary follow-up can coexist with this purpose. A tool result cannot revise
it. Long requests have a message ID for bounded lookup. Use
`session_history_current` with `search_current` or `read_around` for source
details. Reading an old quote does not reactivate its instruction.

The model selects the evidence to check. The host records optional forecasts
and aggregate command counts under `settings.assumption_checks` in the
headless artifact. The user-source card excludes verification judgments.

With native shell receipts, State First can substitute short recoverable
previews for large older command arguments on the wire. The newest two
batches stay intact. Follow the supplied read handle for exact arguments
or output. This never edits the original transcript. A verified ordinary root
can also search its own paired shell arguments with an unranked
`search_current`, then supply the returned `kind=arguments` entry's ID and
offset to `read_slice`. Follow `next_offset` for larger calls. Once a batch leaves
the active window, use `session_history_current` for archived evidence.
In isolated shell mode the ordinary user-source card is omitted. The live
request remains in context. The read-only history port accepts only
`read_current`, `search_current` and `read_slice` within the current request.
It indexes visible assistant text and paired shell calls and results, excludes
history reads themselves, and accepts no peer session selector. Recovery
requires the original session storage. Receipt handles expire with the invocation.

If an approved write is still waiting to run, revising or withdrawing a
standing constraint that was active when the operation was proposed
invalidates that pending replay. For example, replacing
`约束[交付] 审核通过后合并` with `约束[交付] 只开 PR` or sending
`撤销约束[交付]` prevents the old approval from executing the queued write.
This check uses complete, authenticated chat messages, including archived
ones, and checks new input supplied directly with an SDK resume against
the same saved instructions. Ordinary follow-ups and quoted tool output
do not revise a key.
The replacement text never grants permission. New calls still undergo
the current permission checks. This cannot undo a command already started
or remove an account-wide permission rule.

For a total window `W`, preparation reserves working output space and the
counting margin. The input limit is the smaller of the space left and any
independent input ceiling after its margin. The common calculator reserves
additional maintenance headroom bounded by one fifth of that input limit.
The effective trigger is the earlier of the configured window ratio and the
remaining safe input boundary. This avoids the previous fixed-50K behavior that
waited until 95% on a 1M window. Execution/verification task status does not delay
compression past that boundary. Message summaries wait for the current tool
batch to complete. After a newer user turn and with no pending tool work,
an unanswered call from an earlier turn can be archived with its original
transcript intact. Provider prefix-cache hits do not disable maintenance.

### Experimental tool-output pruning

Set `"context_management": {"strategy": "summary", "prune_old_tool_outputs": true}` to opt in.
At the automatic trigger, Bamboo first tries shortening old, completed text
results from recognized build, test and search tools. It protects the two
newest complete tool batches, unfinished calls, file reads and pinned content.
The effective request must expose `session_history_current.read_slice`.
Sessions that require native provider replay use the usual summary path.

The pruning trial aims for a buffer below the trigger equal to 10% of the
trigger, capped at 8,192 tokens. Bamboo commits the pruning view only when the
projected request fits this target. Otherwise it runs the existing summarizer
on saved history. Each preview keeps the result's message ID, and
`session_history_current` can read the saved text by ID and offset. Tool
output that was already shortened at execution can have a separate recovery
file, subject to its retention and screening.

Changing an earlier tool result starts a new model-context prefix epoch.
Subsequent requests and restarts reuse the saved preview until its source
message is archived, removed or replaced. Switching the option off stops
new pruning decisions.

For a reported or configured 1M window with 64K output and 10K safety
triggers at 800K with a 250K target. Smaller windows or larger output reservations
can trigger earlier. Fixed prompts, current user requests and protected content
are feasibility constraints: if they cannot fit the calculated target, Bamboo
reports that failure instead of treating near-limit safety trimming as a completed
summary/archive. The hard input fit remains a distinct final safety mechanism.

An idle ordinary chat can be compressed directly with `/compact` in a
compatible Lotus client or `POST /api/v1/sessions/{session_id}/compact`.
The command uses the selected strategy and its current target without
waiting for the automatic trigger or starting an agent reply. It preserves
the original transcript. The API reports `compacted` with the committed
usage estimate, or `unchanged` when it makes no change.

To select message summaries:

```json
{
  "context_management": {
    "strategy": "message_summary"
  }
}
```

`message_summary` uses only the `content` text of historical user and assistant
messages as summary source. It excludes tool-call names, arguments, IDs, tool
outputs, reasoning, and image/OCR fields. An assistant message that also made
tool calls can still contribute its prose; its tool fields do not enter the
summary. The latest user request remains verbatim in the next model context.
When a tool call or result is marked `never_compress`, the entire completed
batch stays active and counts toward the post-compression target. Other completed
tool exchanges leave the active view. All original messages remain in durable
Session history.

Automatic pressure checks and `compact_context` use the selected message-summary
mode. Its `compact_context.instructions` argument is ignored so tool parameters
cannot re-enter the summary through custom instructions. Pending tool work
defers compression until it completes.
When switching a Session with an existing mixed-message summary, Bamboo rebuilds
from the durable user/assistant prose rather than merging the old summary's tool
details. Choose `summary` or `message_summary` through the Bamboo configuration
API, file, or Lotus context-management settings to opt into summarization.
New configurations and older files that omit the strategy use
`retrieval_window`. Bamboo preserves any explicitly saved strategy,
including `state_first`. Choose `state_first` to add a current-state card
alongside the exact archive.
Read `effective_context_strategy` from the configuration endpoint with
`?effective_context_strategy=true` to confirm the active choice.

The exact-history window archives old turns first. Within the current turn,
each assistant response and its tool results can leave the active window as
one unit. This includes Skill loads and messages marked `never_compress` for
summary strategies. The current request, latest runtime continuation and system
instructions stay in the prompt. Before automatic dispatch, the newest tool
batch may exceed the normal target if it still fits the input limit. This lets
the model see newly retrieved evidence. Larger batches can be archived in full.
Incomplete or ambiguous tool exchanges cannot be split. If these
inputs alone exceed the model input limit, reduce the current input or use a
larger window. Archival leaves the original Session messages intact.
Use `session_history_current` with `search_current` and `read_slice` to recover
eligible saved text in pages.

Retrieval-window commits require runtime persistence and are checkpointed before
the archived state is published or a provider request is sent. The checkpoint
compares the exact pre-archive base while holding the Session write lock; a
concurrent durable transcript change performs no archive write and causes the
engine to rebase, re-account, replan, and rebuild the provider request before a
bounded retry.

Switching to an exact-history strategy normally rebuilds the window from the original
Session messages. If an older summary event has a different number of linked
messages than it recorded, Bamboo keeps the existing summary in the prompt
and archives only active messages. The summary counts toward the input budget
and survives restarts. This preserves continuity without reconstructing missing
text. The summary must be nonempty and match its event. Ambiguous message IDs,
unknown archive links and incomplete retrieval events still block the switch.

The window supports automatic pre-turn archival, explicit model-requested archival
through the argument-free `archive_context` tool, and critical overflow
recovery without generating a new summary. `compact_context` uses the
selected `summary` or `message_summary` mode. Under `state_first` or `retrieval_window`, it fails
closed unless `fallback_strategy: "summary"` explicitly opts into the legacy
summarizer.
Manual requests that are already at or below the target are durably consumed as
no-ops so they do not loop after restart. Failed archive checkpoints remain
retryable and never publish partially archived state.
Candidate fitting projects the exact post-boundary provider request. Provider-
native reasoning/tool-search replay and prior model-context ledger bytes that
the boundary resets count toward trigger pressure, but are reclaimed once (not
misclassified as permanently fixed prompt cost) when calculating the retained
target.
The raw Session transcript remains authoritative. Memory is selective context,
not a substitute for exact history.


## Session storage archives

Bamboo can losslessly compress the history of idle ordinary Root sessions. The
default threshold is 30 days. The first version considers Roots with an empty
Child tree and 1 to 64 MiB of Main data. It archives a file when compression
saves at least 20 percent. The idle clock uses the persisted update time and
the last replacement of Main, including an explicit restore.

- `GET /api/v1/session-storage/archive-preview` reports eligible sessions and
  measured savings. Use `next_offset` to read further pages.
- `POST /api/v1/sessions/{id}/storage-archive` archives an eligible session.
- `POST /api/v1/sessions/{id}/storage-archive/restore` restores the original JSON.
  History reads decode on demand. Continuing the conversation writes the normal
  session file on the first full checkpoint.

These endpoints require Host owner access. Set
`BAMBOO_SESSION_ARCHIVE_ENABLED=true` to enable the daily background sweep.
`BAMBOO_SESSION_ARCHIVE_IDLE_DAYS` overrides the 30-day threshold. Enable archive
writes after all Bamboo Server and SDK processes sharing the data directory can
read the archive format. Restore archived sessions before downgrading those
processes.

## Memory / auto-dream / gardener

Key `memory` is optional. Omitted fields use the defaults below. Background
Dream and gardener toggles default **on**.

| Field | Default | What it does |
|---|---|---|
| `background_model` | `None` | Model used for memory extraction/consolidation background work; falls back to the primary model. |
| `summary_target_ratio` | `0.20` | Desired durable conversation-summary size relative to the raw source tokens represented by it. The shared context target also bounds the available summary space, so an existing summary can be reduced again instead of growing without limit. |
| `summary_safe_window_percent` | `80` | Maximum share of the summarization model's total context window used by each fully rendered map/reduce request, including requested output and the tokenizer safety margin. Input and its margin must also fit any independent input ceiling. |
| `auto_dream_enabled` | `true` | Distill conversation stretches into candidate memories + notebook entries as the session runs. |
| `auto_dream_interval_secs` | `1800` | How often the dream pass runs. |
| `ledger_agenda_injection` | `false` | Opt in to including open ledger records in model requests. The `ledger` tool can query the agenda on demand. |
| `ledger_gardener_enabled` / `ledger_distillation_enabled` | `true` | Background ledger maintenance and distillation. |
| `ledger_gardener_interval_secs` | `21600` (6h) | Ledger gardener cadence. |
| `gardener_enabled` | `true` | Background job that splits "multi-topic blob" memories; **calls no LLM when its deterministic pre-screen finds no candidates.** |
| `gardener_interval_secs` | `86400` (daily) | Gardener cadence. |
| `gardener_volume_trigger` | `25` | Run early once this many new memories have accrued, instead of waiting for the interval. |
| `gardener_max_splits_per_run` / `gardener_min_sections` | `8` / `5` | Cost guardrails on one gardener pass. |
| `dedup_gardener_enabled` | `true` | Background near-duplicate memory merge pass. |
| `dedup_gardener_min_score` | `0.6` | Jaccard similarity threshold to merge. |
| `dedup_gardener_max_merges_per_run` | `8` | Cap per pass. |
| `memory_active_capacity` | `0` (unbounded/off) | Cap on "active" memory count before older ones archive. |
| `capacity_max_archivals_per_run` | `50` | Cap per capacity-enforcement pass. |
| `granularity_freshness_gardener_enabled` | `true` | Background staleness/granularity pass. |

Automatic conversation compression always maps bounded source chunks and then
reduces their summaries, even when the selected source would fit in one model
request. Large terminal results are reduced into bounded multipart sections;
the persisted summary keeps one overall source-derived budget, capped by the
space remaining under the shared context target after mandatory content.

Agents look up saved memory on demand with `memory`. Start with a short
lexical `query` in the appropriate scope, then use `get` for selected results.
Use `session_read` when the task needs continuity notes from the current Session.
`project_prompt_injection`, `relevant_recall`, `relevant_recall_rerank`, and
`project_first_dream` are deprecated compatibility fields. They default to
`false`, and the runtime ignores saved values and legacy aliases.

`memory.project_dream_on_start` defaults to `true`. The Host checks the assigned
Project's Dream before model requests and includes a bounded excerpt when its
source generation is current. The Agent uses `memory` for details the snapshot
does not cover and for facts that need verification. Missing or stale snapshots
keep the regular on-demand lookup path. Set `project_dream_on_start` to `false`
to disable Project Dream orientation, automatic lesson recall and native check
learning. Explicit memory tools keep their own permissions.

### Learning and recall

Bamboo uses the latest user text for lexical lesson matching. It checks the
live Section, then the assigned Project, then Global, stopping at the first
scope with matches. The per-request budget is 150 ms, three rules and 1,200
characters. A Child inherits Section access through verified parent lifetimes.

With memory available, an ordinary Root can learn a validation procedure at
its registered Project root. An explicit `workdir` resolving to that root
counts. Checks in subdirectories have no effect on the procedure.
Bamboo recognizes only these non-interactive
native commands, with no extra arguments or shell composition.

| Check | Commands |
|---|---|
| Tests | `cargo test`, `cargo test --locked`, `npm test`, `pnpm test`, `go test ./...`, `pytest`, `python -m pytest` |
| Compilation | `cargo check`, `cargo check --locked` |
| Formatting | `cargo fmt --check` |

The host uses the terminal exit code, including a matched poll within the
same run. It writes a fixed procedure and hashed evidence to the assigned
Section or, when unassigned to a Section, the Project. It never copies shell
output into that lesson. Each Root lifetime contributes at most one pass and
one failure per procedure and scope. A new procedure needs two more passes
than failures. A nonzero exit suspends recall. Plan mode cannot add evidence.
These checks do not certify other reflections. No embedding or model call is
needed to learn or retrieve a procedure.

`auto_dream_enabled`/`gardener_enabled` intentionally consume model tokens
when on; turn them off (`{"memory": {"auto_dream_enabled": false}}`) for a
minimal-cost deployment.

## Sub-agents + external CLI executors

Key `subagents` (`SubagentsConfig`). The built-in local runtime runs Child
sessions in the Host. Their stored routing identity remains `local-actor`.
Setting `worker_bin` or `worker_args` (even an empty list) selects the process
backend for the default route. Setting only `fabric_dir` leaves native execution
in place. Named `externalAgents` profiles can serve individual roles via
`subagentRouting` while unrelated roles keep the default route.

For a new `SubAgent` chat, omit `role` to start a default Worker. Use
`"role":"reviewer"` for independent review. Bamboo looks up the exact name
in the Project, Global and built-in catalogs, in that order. A project or
global profile can override the built-in reviewer. An invalid or duplicate
profile blocks creation. The name `independent-reviewer` is only a label
unless you install a matching profile.

An unmatched name can still serve as a routing or display label. For an
unmatched non-default role, the compact creation receipt includes
`"named_profile_applied":false`. The Child retains its runtime permissions
and may be able to delegate. If the task requires a restricted reviewer,
check the receipt and the Child's actual capabilities before relying on it.

In an ordinary Standard session, handle quick checks locally unless the user
requests delegation. Reuse a suitable member for related work. Named local
profiles such as `explorer`, `reviewer` and `implementer` are leaf roles by default. Use
`explorer` for a self-contained read-only investigation. If the investigation
itself needs a team, start a default Worker with `SubAgent` and `intent=chat`.
An existing leaf cannot become a coordinator through a follow-up.
Omit `role` and `target` when creating this Worker. This selects the default
route without guaranteeing permission to create a child. Check the Worker's
own `SubAgent.create` capability before expecting a second level. Access to
an existing conversation alone does not allow a new assignment.
Explicitly authorize the scope and budget for further delegation in `message`.
The Worker still needs permission and access to `SubAgent`. With the Root at
depth 0, `subagents.max_spawn_depth` must be at least 2 for a grandchild.

### Bounded delegation for a named member

To let one local member request a separate inspection, install a project or
global profile such as `agents/coordinator.md` under the corresponding Bamboo
data directory. Select one built-in role with `delegate_to_builtin`. The values
are `explorer` and `reviewer`. Omitting the field keeps the member a leaf.

```markdown
---
schema_version: 1
name: coordinator
description: Coordinate a bounded review
delegate_to_builtin: reviewer
tools:
  allow: [Read, Glob]
  deny: [Bash]
---
Review the assigned change. Delegate only the independent check authorized
in the assignment. Report evidence and any gaps to the parent.
```

Start a fresh local chat with `SubAgent` and `role: "coordinator"`. Give it
the task, explicit delegation scope and a budget. When `SubAgent.create`
is callable, this member can issue the following two calls in sequence,
copying the first receipt's `actor_id` into the second call.

```json
{"intent":"chat","role":"reviewer","message":"Review the error handling in client.rs. Return any missing checks and line numbers."}
```

```json
{"intent":"wait","target":"<actor_id>"}
```

This port only starts a new inspection and waits for a direct Child. The Host
keeps the same project and worktree and enforces permissions, depth and
capacity. It rejects new inspections if the coordinator profile changes
or a profile shadows the requested built-in. The inspector's native tools
are limited to the intersection of the two profiles and Host policy, with
only `Read`, `Glob` and `ViewImage` eligible. It cannot run a shell, edit
files or delegate again. Each member retains its own
[peer messaging permissions](guides/SESSION_MESSAGING.md).

The setting applies to new local in-process member chats. It does not
upgrade existing sessions, explicit context packets, Workflows, Tickets
or external workers. Plan mode, enforced read-only mode and disabled tools
still take precedence. Listing `SubAgent` in the profile's native tools
is invalid.

### Opening a local member chat

Send the complete task in `message`. Include the facts the member needs,
its scope, the evidence to return and any limits. For example,

```json
{"intent":"chat","role":"explorer","message":"Check the HTTP timeout in client.rs. Confirm the server limit with the API owner in the backend Project. Return both limits and their sources."}
```

For a new local Worker or built-in explorer, reviewer or implementer,
the Host stores a derived display title and presents the
task once. Its system instructions use the global base, any selected role
and a brief collaboration contract. The member starts without the parent's
private prompt or transcript. A named member retains its verifiable task
packet. Workflows, explicit context packets, custom profiles and previously
stored assignments keep their existing formats.

Use `target` with a direct Child's ActorId to continue that conversation.
When available, [session_message](guides/SESSION_MESSAGING.md) lets even a
leaf ask an existing peer directly. Confirm the recipient before sharing
information. Contacting a peer neither creates another Child nor transfers
tool access, approval or ownership of the original task.

Set per-Root budgets on every Host sharing the store and restart them together.
For example, set `max_admitted_per_root` to 2, `max_child_births_per_root` to 8
and `max_child_activations_per_root` to 20 for two concurrent leases across up
to eight Child identities and twenty activation attempts. Activation credits
measure scheduling work. Provider token usage and monetary cost vary per run.
Cumulative limits include retained history at startup and deletions recorded
while cumulative accounting is enabled. They cannot reconstruct earlier
deletions. Each Root has its own allowance. The Root itself consumes no credits.

With local Root waiting enabled, the native scheduler starts automatic Child
launches in order within each Root. Other Roots can start while one waits.
Pending launches share the existing 128 queue slots across Roots. The wait
timeout starts when the launch requests its local permit. A nested launch
can therefore time out if its own parent holds the last slot. A refused
automatic launch records a terminal result for that generation without
creating a run. The parent can retry with a new launch generation.

| Field | Purpose |
|---|---|
| `max_concurrent` | Cap on simultaneously running sub-agents (default: 200). |
| `max_admitted_per_root` | Optional positive cap on unexpired Child Actor leases in one Root tree. Native tasks, owned local Actors, and broker placements using the Host's Actor Directory share it. A reservation counts before the Child starts and releases capacity on completion, cancellation, or lease expiry. |
| `max_descendants_per_root` | Optional positive cap on retained Child sessions in one Root tree, including nested and completed Children. Each durable Child identity counts once, and deleting the session frees its slot. |
| `max_child_births_per_root` | Optional positive cumulative cap on durable Child births across all depths, including idle drafts. Reusing a Child avoids spending another birth. Deletion leaves the cumulative charge in place. |
| `max_child_activations_per_root` | Optional positive cumulative cap on Host Actor Directory Child activation attempts across all depths and placements. Each new reservation costs one credit, including retries and replacements. Exact replay, renewal, and rejected claims cost zero. Terminal outcomes and lease expiry free concurrency while preserving spent credits. |
| `root_admission_wait_ms` | When `max_admitted_per_root` is set, native Children wait in FIFO order for a local Root slot for up to 20,000 ms by default. Set `0` to fail immediately or specify a timeout up to 30,000 ms (larger accepted values are clamped). A cancelled wait releases its queue position. A timeout or refused admission closes that pending automatic launch and reports the failure to a waiting parent. Durable lease and cumulative budget checks still apply, including for broker and other Host placements. |
| `max_spawn_depth` | Maximum depth for new child sessions. Defaults to 4. A root is at depth 0, and 0 disables new children. |
| `max_total_secs` | Total time limit for a built-in local Child run in seconds (default: 3600). |
| `max_idle_secs` | Time without recognized activity before cancelling a built-in local Child run, in seconds (default: 900). |
| `worker_bin` / `worker_args` | Override the sub-agent worker binary/args (defaults to the current `bamboo` binary's `subagent-worker` mode). |
| `fabric_dir` | Worker discovery directory. Defaults to the persistent subagents directory. |
| `executor` | Child executor: `"echo"` (test stub) \| `"bamboo_runtime"` (default — a full nested Bamboo agent loop) \| `"claude_code"` \| `"codex"`. |
| `claude_code_binary` | Override the Claude CLI used inside `claude-agent-acp`. Otherwise use the bundled CLI. |
| `claude_code_model` | Claude SDK model override. |
| `claude_code_permission_mode` | Requested mode. Defaults to explicit `default`. Typed read-only always restricts tools and uses `plan`. |
| `claude_code_inherit_user_config` | Enable user settings. Disabled by default. Read-only ignores user and project settings. |
| `claude_code_forward_env` | Extra environment variable **names** forwarded verbatim into the child (on top of a fixed allowlist: `HOME`/`PATH`/`SHELL`/`TERM`/`LANG`/`LC_*`/`TMPDIR`/`USER`/`LOGNAME`). |
| `codex_binary` / `codex_model` | Codex CLI and optional ACP model override. The Worker prepares the adapter and default CLI on first use. |
| `codex_mode` | `"exec"` (default, non-interactive) or `"app_server"` (parent approval relay). Both use a fresh ACP process per activation. |
| `codex_auth_mode` | `"inherit"` \| `"api_key"` \| `"custom"` \| `"bamboo"`; unset defaults to the recommended `"bamboo"` parent-provider mode. |
| `codex_base_url` | Absolute HTTP(S) URL for `custom` mode only; credentials, query parameters, and fragments are rejected. |
| `codex_wire_api` | `"responses"` (the only protocol accepted by supported Codex CLI versions). |
| `codex_provider_key_ref` | Existing Bamboo provider credential reference used only by `custom` mode; the key is injected through an environment variable and is not written to the generated Codex config. |
| `codex_forward_env` | Extra environment names after `env_clear()`; `api_key` mode requires an explicit `OPENAI_API_KEY`, and other modes reject it. `CODEX_*` and Bamboo's managed provider-key variable are reserved. |
| `codex_sandbox` | Optional explicit `"read-only"` \| `"workspace-write"` \| `"danger-full-access"`. Unset derives a safe value from the child profile and live parent bypass posture. |
| `codex_approval_policy` | Exec mode accepts optional `"never"` \| `"on-failure"`; app-server mode accepts unset or `"on-request"`. Cross-mode combinations are rejected. |
| `codex_network_access` | Enables network access inside `workspace-write`; incompatible with an explicit `read-only` sandbox. |
| `codex_allow_danger_bypass` | Second gate for disabling the OS sandbox. The live parent must also be in bypass mode; root workers always downgrade and warn. |
| `remote_placements` / `schedulable_placements` | Pin a role to a remote route or select an eligible worker from a scoped pool. A fixed route takes precedence. |
| `mcp_role_allowlist` | Restrict which MCP servers a sub-agent role may see. |

### Permission limits for remote workers

Add `allowed_permission_modes` to each worker's `host_capabilities` in the
scoped broker peer policy. Configure both machines explicitly when they have
different permissions. For example, a review worker could use the first list
below and a development worker the second.

| Worker | `allowed_permission_modes` |
|---|---|
| Review | `["plan", "default"]` |
| Development | `["plan", "default", "acceptEdits"]` |

The broker matches the **effective** mode after Host policy resolution.
Modes are exact values. The other supported values are `"dontAsk"`, `"auto"`
and `"bypassPermissions"`. An empty list blocks all execution. Omission keeps
the legacy behavior without this additional filter. Null and unknown modes
are invalid. Update the Host and broker before enabling this field.

The list limits admission to fenced Runs. An explicitly restricted target
also rejects ordinary Run, Ask and Task execution. The list grants no OS
permissions, credentials or tools. Configure project, workspace, network,
executor and tool requirements separately. The `tools` list describes
placement capabilities. Keep execution restrictions on each worker.

The Host discovers connected, authorized destinations for each pool request.
It selects and reserves capacity atomically by active slots divided by
configured slots. At equal load it prefers narrower mode and tool lists,
then fewer previous reservations, then stable host identity. Counts refer to
this Host's registry. Use one slot per serial runtime and independent
authenticated parent mailboxes for concurrent routes. One mailbox has one
reply reader. Each worker advertising slots needs a unique `host` identity
across the brokers used by the same Host registry. A scoped broker rejects
duplicate capacity identities at startup.

If capacity or presence changes before reservation, the Host can query the
pool twice more after 100 ms and 300 ms. It never changes the requested
mode, redirects a pinned worker or resends a Run after possible delivery.
When every candidate fails the mode check, the placement decision reports
`permission_mode` and no Run is dispatched.

### Restrict a pool to a cluster

Use a Cluster Fabric group to narrow a scheduled role's authorized pool.
For example, to keep builds on the team's Macs, set the following fields
on an existing `subagents.schedulable_placements` entry. Retain its WSS
endpoint, token environment variable, CA and placement requirements.

```json
{
  "role": "builder",
  "pool": "build-workers",
  "broker_parent": {
    "parent_mailbox": "build-parent",
    "parent_role": "host",
    "cluster": "team-macs"
  }
}
```

1. Register one node per isolated Worker in Cluster Fabric. Set
   `deploy.default_role` to `build-workers` and add the nodes to `team-macs`.
   Each Worker needs a unique identity, private data directory and checkout.
2. In the scoped broker policy set each Worker peer's `host` to the **full
   node ID** and its role to the pool. Grant the parent presence and fenced
   Run access to the intended destinations. Give each serial Worker one
   slot and set its permission modes. Start the scoped Workers separately.
   Inventory changes do not launch processes or distribute credentials.
3. Load the role bindings at Host startup. For four concurrent routes, use
   four distinct roles with four independently authorized parent mailboxes
   and credentials. Each can target the same cluster. Allow enough Child
   concurrency and Root admissions. One mailbox has one reply reader.

The Host reads current group membership for each selection and checks it
again before dispatch. Only enabled, trusted nodes with a unique ID and
matching pool qualify. Broker authorization, live presence, capacity, task
permissions and environment checks still apply. Use the revision-checked
node and cluster settings to change membership while the Host runs. Removing
a member blocks new dispatches through this binding. Already accepted work
can finish. Rotate or revoke broker access separately when needed.

An empty, missing or ambiguous group has no eligible members. An embedded
runner without a live configuration source cannot dispatch cluster-bound
work. Omit `broker_parent.cluster` for the original pool behavior. Fixed
routes take precedence and do not use this filter. Restart the Host to
change the configured role, cluster binding or parent credentials.

### Private broker certificates

For an external WSS broker, set `tls_ca_cert` beside `endpoint` in the
external broker settings (`broker.json` on a legacy installation). Use an
absolute path to a PEM file on the Host, for example `/etc/bamboo/root.pem`.
The Host uses those roots for Ask, MCP, Child links, receipt recovery and
deployment checks. Omit the field to keep system trust. A configured file
requires `wss://`. If it is missing or invalid the connection fails.
Certificate hostname checks still apply. When the trust roots change,
a new Ask using the same broker mailbox waits for earlier replies before
taking over that subscription. The wait counts toward the Ask timeout.

Set `cluster_fabric.nodes[].deploy.tls_ca_cert` to a file already installed
on that node. Local workers inherit the Host path unless overridden. SSH
workers use their own path or system trust. Bamboo sends the node path in
`bus.tls_ca_cert` and `broker-agent serve --tls-ca-cert`. It never copies the
file. For a reverse tunnel the certificate must cover `127.0.0.1`. With
no explicit port, system SSH uses the original WSS address directly.
Stored-key and password SSH require an explicit port for forwarding. An MCP
proxy with a different endpoint uses its own system trust. On-demand Docker
and SSH deployments outside the fabric continue to use their system roots.

### Scheduled Child placement

Upgrade the broker before the Host. The Host asks for connected workers that
the parent may send a fenced Run to. An older broker that cannot answer this
request leaves the route unavailable. A role subscription alone grants no
dispatch rights. Check the parent’s presence grant, fenced Run destinations,
worker capabilities and available slots.

Host owners can read `GET /api/v1/bamboo/settings/placement-decision`. The
response includes the server time in `observed_at` and `last_decision`, which
is null until this Host makes a scheduling decision. Restarting clears it.
Check the decision’s own timestamp, role and pool before using the result.

- `pool_bindings` maps roles to pools on the active runner, including roles
  with no eligible workers. Fixed routes take precedence and are excluded.
  An empty object means no pool mappings. A missing or null field means
  unknown, including unsafe identifiers, conflicting runners or more than
  32 bindings. No worker identity or dispatch is implied by a mapping.
- `candidates` counts permitted destinations and `eligible` counts those that
  passed the placement checks. A successful dispatch can still have rejected
  candidates. Their reasons appear in `blockers`.
- `missing_tools` lists up to 16 required tool names. If it includes
  `session_message.send`, review the operator policy for the intended worker.
- For a bound cluster, `cluster_members` counts enabled, trusted inventory
  records for this pool at selection, including offline nodes.
  `cluster_membership` in `blockers` indicates an excluded identity.
  A paused or untrusted member can report `paused` or `trust`.
- `dispatched` means the broker acknowledged the fenced Run. Completion and
  model activity are separate events. An unconfirmed delivery can still be
  pending. Check the original Run before considering another submission.
- `worker_label` is optional. A confirmed placement without a unique safe
  alias uses the pool name in the session list. An unassigned session has
  an empty placement host.

### Managed Worker adapters

On first use of Claude Code or Codex, the Worker looks for a verified managed
copy, then an exact adapter version on its trusted absolute PATH. If neither is
available, Bamboo downloads the selected runtime over HTTPS. Codex also needs
a compatible CLI. A missing default CLI triggers managed provisioning.
Explicit CLI overrides take precedence and must work on the Worker machine.
The generic ACP interface and other executors never trigger this installation.

Bamboo pins the adapter and dependencies to tested releases. The catalog
covers x64 and arm64 on macOS, glibc Linux and Windows. On other platforms
provide compatible external tools. Keep the data directory private. Allow
space for large downloads, extraction and installed binaries. No global npm,
Node installation or administrator rights are needed. Installation does not
sign in or grant tool permissions.

The following commands inspect or preinstall runtimes on **each Worker host**.
Use the same account and data directory as the Worker. Status probes installed
tools without downloading. Replace `all` with `claude` or `codex` for one runtime.

```sh
bamboo acp-adapters status
bamboo acp-adapters install all
bamboo acp-adapters status --data-dir /path/to/bamboo-data
```

The default store is `acp-adapters` under `BAMBOO_DATA_DIR` or `~/.bamboo`.
Bamboo verifies file hashes before reuse and replaces damaged copies on demand.
A Bamboo upgrade can select a new version alongside the previous one. Older
versions and quarantined damaged directories remain on disk. Remove obsolete
directories only when no Workers rely on them. External tools are never updated.
Set `BAMBOO_ACP_OFFLINE=1` after preinstallation to prohibit adapter downloads.
A missing runtime then stops activation. This switch applies only to installation.

Restart the Host to apply the Root Child limits. Hosts that share a Session
store use the same configured limits. A native Child coordinator keeps its
local Root admission slot through completion publication.

When the nesting cap changes, the host applies it to later child creation.
Existing child sessions and their history stay available. The tool set of a
worker stays fixed for that worker's lifetime. New workers receive the latest
nesting capability. The host derives depth from the session's parent chain.

Set the time limits in System Settings under Sub-agent or send a config patch
such as `{"subagents":{"max_total_secs":10800}}`. Both fields take positive
integer seconds. Clear an override with `null`. The next local Child run reads
the saved limits at launch, with Host-owned per-session overrides taking precedence.

A Supervisor can shorten the total time for one new local Bamboo Child through
the SubAgent tool.

```json
{"intent":"chat","message":"Check the failing tests and report the cause.","max_total_secs":120}
```

Use whole seconds from 1 through 4294967295. Omit the field to keep the Host
policy. A supplied value caps each run of this Child at the smaller of the
request and the effective Host limit. It leaves other children, idle detection
and the managed Work lifetime policy unchanged. Existing targets, replies,
legacy actions and remote runtimes cannot set this limit.

```json
{
  "subagents": {
    "executor": "claude_code",
    "claude_code_model": "claude-sonnet-4-6",
    "claude_code_permission_mode": "acceptEdits",
    "claude_code_forward_env": ["MY_TOOL_TOKEN"]
  }
}
```

The same `claude_code_*` and `codex_*` field sets are duplicated per-agent under
`ExternalAgentProfile` (`Config.extra["externalAgents"]`,
`bamboo-engine/src/external_agents/config.rs`) when you need different
external CLI executor settings for different named agents rather than one
global default.

Install the [Claude ACP adapter](claude-code-executor.md) on each Worker host
before upgrading. Existing settings select the ACP profile in `src/acp_worker`.
Previous direct CLI state is left untouched. The first ACP turn rebuilds
context from the supplied Bamboo history.

For Codex configuration, billing implications, isolation details, and the
per-run Bamboo token contract, see [`codex-executor.md`](codex-executor.md).
Lotus validates this section with `POST /bamboo/config/validate`; its binary
Detect action calls `POST /bamboo/config/codex/detect`, which returns the
resolved `path` and `version` only after the same preflight used at worker
spawn.

## MCP servers

On-disk key `mcpServers` (legacy `mcp` alias still read), typed field
`Config.mcp: McpConfig`:

```json
{
  "mcpServers": {
    "version": 1,
    "servers": [
      {
        "id": "filesystem",
        "name": "Local filesystem",
        "enabled": true,
        "transport": {
          "type": "stdio",
          "command": "npx",
          "args": ["-y", "@modelcontextprotocol/server-filesystem", "/path/to/allow"]
        },
        "request_timeout_ms": 60000,
        "healthcheck_interval_ms": 30000,
        "allowed_tools": [],
        "denied_tools": []
      }
    ]
  }
}
```

`transport` is one of three shapes (tagged by `type`): `stdio`
(`command`/`args`/`cwd`/`env`/`startup_timeout_ms` — spawns a child process),
`sse` (`url`/`headers`/`connect_timeout_ms`), or `streamable_http` (same shape
as `sse`, MCP's newer single-endpoint transport). `reconnect` controls
auto-reconnect backoff (`enabled`, `initial_backoff_ms`, `max_backoff_ms`,
`max_attempts`, 0 = unlimited). `allowed_tools`/`denied_tools` filter which of
the server's advertised tools are actually exposed (empty `allowed_tools` =
all allowed). Run `bamboo mcp --help` for the management commands.
For SDK integration, see the [MCP client example](../examples/mcp_client.rs).

When Bamboo starts with saved MCP settings, an unreachable server stays
enabled and reports a connection error. Other servers can still publish
their tools. For example, if a remote document service is offline, you can
keep using a local filesystem server. Reconnect the document service when
it recovers, or disable it to keep its settings without starting it.

Adding an enabled server, enabling a server, or replacing a live connection
still requires successful initialization. If Bamboo returns
`mcp_initialization_failed`, the previous settings and live tools remain in
effect. Save a new server with `enabled: false` to configure it before it is
reachable.

Set `task_tools` on a server to list the exact original names of non-interactive
tools that can use the [MCP Tasks extension](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks).
The list defaults to empty and the normal tool filters still apply. A compatible
server can return the tool result immediately or acknowledge a pending task.
In an eligible Native Root turn containing one tool call, Bamboo records a
paired running receipt with a unique task handle and delivers the result to
the same conversation. If the Inbox is full, the live Host retains the
result and retries delivery. Tool batches and calls with a post-tool hook
wait inline. The original `request_timeout_ms` applies throughout polling.
An exact Stop can request cancellation after the calling run has finished.
Bamboo reports an unconfirmed outcome if it cannot establish the peer's
terminal result. Polling belongs to the live Host. Bamboo never automatically
replays the original call.

## Notifications

Key `notifications` (`NotificationsConfig`):

```json
{
  "notifications": {
    "desktop": { "enabled": true },
    "ntfy": { "enabled": true, "base_url": "https://ntfy.sh", "topic": "my-bamboo-alerts", "credential_ref": "notification.ntfy.token", "configured": true },
    "bark": { "enabled": false, "base_url": "https://api.day.app", "credential_ref": "notification.bark.device_key", "configured": false }
  }
}
```

`desktop.enabled: Option<bool>` — `None` auto-detects (on for a standalone
`bamboo serve`, off when running under a `--parent-pid` sidecar, since the
host app usually owns notifications there). `ntfy`/`bark` are push-relay
channels; `ntfy.token`/`bark.device_key` live only in the isolated encrypted
credential store. Ordinary `config.json` and parseable rotated backups contain
only stable `credential_ref`/`configured` metadata, never plaintext,
ciphertext, or a UI mask. Legacy plaintext/ciphertext is migrated idempotently
through the recoverable config/credential manifest.

`GET /bamboo/config/notifications` returns the current credential revision,
health, source, channel metadata, and per-channel configured/source/update
status without a secret slot. Notification updates use `POST /bamboo/config`
with only `expected_revision` and `notifications` in the request. Omitting a
secret keeps it, `null` or `""` clears it, and a non-empty string replaces it;
masks and client-supplied `credential_ref`/`configured`/ciphertext are rejected.
Notification changes cannot be combined with another root domain in one call.
`"notifications": null` is an explicit domain reset: both credentials are
cleared and notification metadata returns to defaults in the same transaction.
`bamboo config set notifications.ntfy.token ...` and the Bark equivalent route
through the same manifest transaction.

All three channels feed the same
`AgentEvent::Notification` category/priority policy — see
`crates/infra/bamboo-notification`.

## `connect` — the IM bridge

**Deprecated.** Use [Magpie for new Telegram and Feishu/Lark setups](guides/CONNECT.md).
Existing platform entries remain supported for the compatibility release.
See [the migration guide](guides/CONNECT.md#migrate-to-magpie) for the
credential, Project, workspace and session mapping.

The Connect section lives in `${data_dir}/connect.json`. Use
`GET /api/v1/bamboo/config/connect` to inspect its revision, credential
health and read-only `deprecation` status. The status is outside the stored
section. A configured bridge logs one migration warning at startup. Empty
platform lists start no receivers. Restart Bamboo after changing entries.

Settings writes use the current Connect revision and explicit credential
actions. The section stores credential references and configured flags.
Bamboo manages the secrets separately in `credentials.json`. Never put
plaintext tokens or app secrets in a settings file.

## `plugin_trust`

Key `plugin_trust` (`PluginTrustConfig`) — the trust policy for `bamboo
plugin install <url>` (see [Plugins how-to](guides/PLUGINS.md)):

```json
{
  "plugin_trust": {
    "trusted_hosts": ["github.com/bigduu/"],
    "trusted_keys": [
      { "label": "nova official", "algorithm": "ed25519", "public_key": "<hex>" }
    ],
    "enforcement": "strict"
  }
}
```

`trusted_hosts` — host+path prefixes a `url`-source install's URL must match
to skip `--allow-untrusted-host`. `trusted_keys` — ed25519 public keys (hex)
trusted to sign plugin bundles (defaults ship the official nova + magpie
keys); a bundle signed by one of these skips `--allow-unsigned` AND, per the
trust model, also satisfies the checksum requirement (a verified signature is
strictly stronger than a pasted `sha256`). `enforcement` — `"strict"`
(default) or `"off"` (accepts a bool too: `true`==strict, `false`==off);
`"off"` is the config-level equivalent of passing `--insecure` to every `url`
install, for a private/dev instance that never wants confirmation prompts.
Local (`local_dir`/`local_archive`) installs are never subject to this policy
— it only gates network downloads.

## Keyword masking

Key `keyword_masking` holds an ordered `entries` list. Each entry has a
`pattern`, a `match_type` of `exact` (substring) or `regex` (Rust regex),
and an `enabled` flag. The provider scanner replaces matches with
`[MASKED]` in eligible string values of the serialized request. Later rules
can match earlier replacements. Protocol fields such as model names, IDs,
URLs, signed thinking and opaque blobs have exclusions. A rule cannot
guarantee removal from every field. In particular, JSON encoded inside a
string is scanned as text and a match can alter its structure.

### Restore an agent reply or a local file path

Host owners can enable two independent options under `keyword_masking.presets_v2`
in the model policy. Both default to false. For example,

```json
{
  "entries": [],
  "presets_v2": {
    "actions": { "email": "mask", "path": "mask", "credential_mode": "block" },
    "restore_replies": true,
    "restore_file_paths": true
  }
}
```

* `restore_replies` lets the Host restore exact aliases in ordinary agent
  replies. An email such as `alex@example.invalid` can travel as
  `[EMAIL_a1b2…]` and appear locally as the original. Unambiguous manual
  substitutions use distinct `[MANUAL_…]` aliases on this route. Previews
  still show `[MASKED]` for manual rules. If manual rules hide secrets,
  leave reply restoration off. Use the credential preset to block them.
* `restore_file_paths` only restores entire PATH or USER segments in the
  top-level `file_path` of native Read, Edit and Write or `path` of native Glob.
  For example, `/Users/[PATH_3af2…]/notes.txt` can resolve to
  `/Users/demo/notes.txt` before normal validation and permissions.
  Custom tools with the same names, shell commands and external tools
  receive no substitutions from this setting.

Aliases here are abbreviated. Only values issued for the current agent
request are eligible. The in-memory map holds up to 4,096 values, 4 KiB
each, 1 MiB total. It is discarded after processing that response. No
credential preset, reasoning, signature or protocol event is restored.
Local history, the UI, logs and exports may contain the restored text.

Ordinary text streams until the first known alias. The Host buffers the
remaining text to check the whole reply. It leaves aliases unchanged if
masking the proposed text would not reproduce the model's text exactly,
if the reply exceeds 1 MiB, or if it contains link, image or HTML markers.
This also protects against context changes such as a bare home folder
name echoed outside its path. File paths undergo the same replay check.

The owner-only `GET /api/v1/bamboo/keyword-masking` returns `activity`
for the currently loaded providers. `requests` counts request preparations
with replacements, including rebuilt retries. `replacements` and
`by_category` count substitutions. `restored_text` and
`restored_tool_arguments` count restored occurrences, including repeats.
Preview and blocked requests do not increment these counters. Reloading a
provider resets its totals. The activity object contains no samples,
aliases, rules or session identifiers.

### Preview manual rules

Host owners can POST JSON to `/api/v1/bamboo/keyword-masking/preview`.
Omit `entries` to use the currently published list. Include the entire list
to try a draft. An empty array disables all rules for that preview.

```json
{
  "text": "demo 青熊示例!",
  "entries": [{ "pattern": "\\p{Han}+", "match_type": "regex" }]
}
```

The selected Host receives the sample and returns `demo [MASKED]!` in
`text` with `replacements` set to 1. Unmatched text is returned verbatim.
Use synthetic samples. The preview makes no provider calls and saves no
changes. A remote Host receives the sample even when no model is configured.

Version 1 reports `source` (`draft` or `published`), `enabled_rules` and
`coverage.scope` (`manual_text`). It checks one eligible text value. It
does not inspect image pixels, attached file bytes, protocol fields or
outgoing tool calls. History, logs, exports and UI hiding have separate
policies. This endpoint does not determine a Chat or Vision destination.

`matches_published` compares the full ordered list with the published rules.
`provider_runtime` always describes the Host's published settings at the
start of the preview, independently of the draft. `published_revision` and
`applied_revision` are model-policy section revisions. Only `applied`
confirms a successful provider publication with matching inputs and
revision. `pending` indicates a mismatch, `failed` a recorded application
failure and `unknown` insufficient evidence. An earlier applied revision
can remain visible after a failure. This receipt does not describe requests
already in flight or guarantee a particular route.

The sample limit is 4096 UTF-8 bytes. Each replacement pass is limited to
16 KiB of output. The request body is limited to 128 KiB, with up to 100
rules of 500 bytes each. Invalid enabled patterns or unsupported options
return HTTP 400. Exceeding a sample, output or body limit returns HTTP 413.
Busy workers return HTTP 429. A failed preview provides no coverage result.

## Permissions

Lives under the `"permissions"` key inside `Config.extra` (the flatten
catch-all — not yet promoted to a typed top-level field). Shape
(`SerializablePermissionConfig`, `crates/infra/bamboo-permission/src/config.rs`):
`whitelist: Vec<PermissionRule>`, `enabled: bool`, `session_grant_duration_secs`
(default `1800`), `mode: Option<PermissionMode>`, `confirm_threshold:
Option<RiskLevel>`, `ask_rules: Vec<String>` — glob-ish patterns like
`"Bash(rm -rf *)"` that force a confirmation prompt even under the legacy
`bypassPermissions` mode. The design invariant: bypass skips ordinary prompts
but still asks for the user's own `ask_rules` and a small hard-coded set of
catastrophic commands (`sudo`, `curl | sh`, `dd`, `rm -rf /`, …). The stronger
`auto` mode emits no approval prompt, including for those forced-ask cases, but
still enforces explicit policy and platform denials.

### Native shell sandbox on macOS and Linux

Set `BAMBOO_SHELL_SANDBOX=project` in the Host environment to confine native
`exec_command` invocations. Select one canonical absolute project directory with
`BAMBOO_SHELL_PROJECT_ROOT`. A session must also have that same Host-bound
workspace. Its `workdir` may select a subdirectory. The default mode is `off`.

Build the native policy helper on the operating system and architecture where
Bamboo runs. Install it in an operator-controlled directory outside the project.
The optional second argument selects an existing Codex repository containing
the pinned commit. The builder otherwise fetches that commit from OpenAI.
Linux builds also need a C compiler, `pkg-config` and libcap development files
(`libcap-dev` on Debian and Ubuntu).

```sh
scripts/build-shell-policy.sh "$HOME/.local/lib/bamboo"
export BAMBOO_SHELL_POLICY_HELPER="$HOME/.local/lib/bamboo/bamboo-shell-policy"
export BAMBOO_SHELL_PROJECT_ROOT="$(cd /path/to/project && pwd -P)"
export BAMBOO_SHELL_SANDBOX=project
bamboo serve
```

The Host also looks for `bamboo-shell-policy` beside its executable when
`BAMBOO_SHELL_POLICY_HELPER` is unset. Both platforms use the Codex minimal
platform reads, the project write grant, a private temporary directory and
restricted networking. Codex protects repository metadata including `.git`.
Commands start with `/bin/sh`, a system-only `PATH`, and a private `HOME` and
`TMPDIR`. Login-shell configuration and Host environment credentials stay
outside the child environment.

Linux uses bubblewrap namespaces and seccomp. A compatible system `bwrap`
in the system PATH takes precedence. The builder also supplies Codex's pinned
bubblewrap and embeds its checksum in the helper. Keep the installed
`bamboo-shell-policy` symlink with its complete bundle. The Linux runtime must
permit unprivileged user namespaces and the operations bubblewrap needs.
Containers that block those operations receive a preflight error. Linux
minimal platform reads include system trees such as `/usr` and `/etc`.
[Pinned Linux sandbox source](https://github.com/openai/codex/tree/a956835d020762cb2b570053af06f643a11c0ecc/codex-rs/linux-sandbox)
· [Bundled bubblewrap source](https://github.com/openai/codex/tree/a956835d020762cb2b570053af06f643a11c0ecc/codex-rs/vendor/bubblewrap).

macOS uses Seatbelt. On installations where Xcode supplies Git,
`/usr/bin/git status` can stop at `xcode-select` because the developer tools
are outside the minimal read grant.
Linked worktrees can also use Git metadata outside the project. Git, external
SDKs, Homebrew tools and shared caches need their own verified access policy.

Bamboo checks sandbox enforcement before executing command text. An invalid
setting, missing binding or helper, unsupported platform, or failed preflight
returns a tool error. Interactive input, EOF, output retention and stop use the
existing per-session command handle. A stop confirms cleanup after process-group
reaping and private directory removal. A removal failure is reported in the
terminal tool result and leaves cleanup unconfirmed. File tools, plugins,
browsers and external agent executors have their own permission boundaries.
This source integration requires a separately built helper. [Pinned Codex policy source](https://github.com/openai/codex/tree/a956835d020762cb2b570053af06f643a11c0ecc/codex-rs/sandboxing).

To exercise a real Host, a loopback provider and persisted tool history, run
`python3 scripts/project-shell-sandbox/verify-server.py /path/to/bamboo /path/to/bamboo-shell-policy`.
Add `--expect-unavailable` to verify refusal in a Linux runtime where bubblewrap
cannot start.

## Model limits (`model_limits.json`)

`${data_dir}/model_limits.json` supplies context and output limits for individual
models or model families. The legacy standalone representation uses a raw array.

```json
[
  { "model_pattern": "my-custom-model", "max_context_tokens": 136192, "max_output_tokens": 8192 }
]
```

`model_pattern` is either an exact model id or a literal substring of the
runtime model id; `*` and other glob characters have no special meaning.
Among substring matches, the longest pattern wins.

`max_context_tokens` configures a **joint input and output window**.
Bamboo checks the selected route for independent input, output and combined
limits. Where configuration and metadata both provide a ceiling, the lower
value applies. An omitted output field can use the provider's value. The sum of
independent input and output ceilings is a planning bound when the joint window
is unknown.

For ordinary Agent turns with model limits, Bamboo reserves working space
during context preparation and recomputes the output allowance after projecting
the final input and tools. A joint window bounds numeric output by the space
left after the measured input and `safety_margin`. When an independent input
ceiling is smaller, the compression trigger, target and default counting margin use that
smaller window. Numeric body overrides can lower the wire cap. Set the routed
model through provider settings so Bamboo resolves its limits before sizing the
request. Dynamic sizing rejects a body patch that changes that model. Body
patches that rewrite prompt content can change the provider's actual token count.

The modular configuration store persists this section in a revisioned
`{schema_version, revision, data}` envelope. Runtime loading accepts both that
envelope and the legacy raw array. Hosted agent runs use their server's live
validated section snapshot at the start of every agent round. Invalid or
temporarily deleted files retain the last-known-good limits and report section
health errors; a valid repair is adopted by the existing configuration watcher.
Standalone SDK and headless runtimes without a host section handle continue to
read their instance-local sidecar each round. An explicit session/child or
engine-level `TokenBudget` remains an intentional higher-priority override. Manage the
section through Bamboo's settings API instead of hand-editing it while the
server is running.

The file stores explicit overrides. When context and input limits are unknown,
Bamboo uses a 475,000-token window for prompt fitting, compression, and usage
display. If output limits are also unknown, model requests omit optional
output fields. Existing `unlimited_output` entries are ignored.
The Messages protocol requires `max_tokens`. Bamboo uses the configured or
reported output ceiling when available. Explicit run budgets and retries can
also supply a numeric allowance. When a chat round would otherwise defer to
the provider default, direct and Bodhi-proxied Messages requests use 65,536
tokens for that request. Any known remaining model window still bounds the
request. This fallback never becomes a model capability or a Work reservation.
Set `max_output_tokens` for a different ceiling or for operations that need
a known limit, such as context summarization.

Provider limits come from the selected route's catalog and are cached briefly.
If the configured catalog and generation headers differ for a model, Bamboo
keeps the catalog ID and omits its capacities. Configure limits explicitly for
that generation route.

## Schedules (`schedules.json`)

Also a separate file, `${data_dir}/schedules.json` (not part of
`config.json`) — timed/cron tasks managed by `bamboo schedules
list|show|create|delete|run|runs` or the `/bamboo/schedules` HTTP routes. Each
entry (`ScheduleSpec`) has an `id`/`name`/`enabled`, a `trigger` (`Interval`
\| `Once` \| `Daily` \| `Weekly` \| `Monthly` \| `Cron`), an optional
`timezone`, `start_at`/`end_at` bounds, a `misfire_policy` (what happens if
the process was down when a fire was due: `RunOnce` (default) \| `Skip` \|
`CatchUpAll` \| `CatchUpWindow`), an `overlap_policy` (`Allow` \| `Skip` \|
`QueueOne`, default `QueueOne`), and `run_config` (the prompt/session
parameters for the fired run). Not meant for hand-editing — use the CLI/HTTP
verbs, which validate the trigger shape.

## Environment variables

Every `BAMBOO_*` variable Bamboo reads, grouped by what it affects. All are
optional; file config plus built-in defaults cover a fresh install.

**Bootstrapping / core:**

| Var | Effect |
|---|---|
| `BAMBOO_DATA_DIR` | Data directory (default `${HOME}/.bamboo`). |
| `BAMBOO_PORT` | Server port override. |
| `BAMBOO_BIND` | Server bind address override. |
| `BAMBOO_PROVIDER` | Default provider override. |
| `BAMBOO_HEADLESS` | Enable headless auth mode. |
| `BAMBOO_WORKERS` | Actix worker-count override (CLI-level). |

**Provider runtime overrides** use the `BAMBOO_OPENAI`, `BAMBOO_ANTHROPIC`,
and `BAMBOO_GEMINI` prefixes with the `_API_KEY`, `_BASE_URL`, and `_MODEL`
suffixes. [Provider variables and account scope](#choosing-a-provider-and-model).

**Deprecated memory variables** (ignored):
`BAMBOO_MEMORY_PROJECT_PROMPT_INJECTION`, `BAMBOO_MEMORY_RELEVANT_RECALL`,
`BAMBOO_MEMORY_RELEVANT_RECALL_RERANK`, `BAMBOO_MEMORY_PROJECT_FIRST_DREAM`.

**Server hardening / networking:**

| Var | Effect |
|---|---|
| `BAMBOO_RATE_LIMIT_PER_SECOND` / `BAMBOO_RATE_LIMIT_BURST` | Governor rate-limiter tuning. |
| `BAMBOO_RATE_LIMIT_TRUST_XFF` / `BAMBOO_RATE_LIMIT_TRUSTED_HOPS` | Trust `X-Forwarded-For` behind N reverse-proxy hops. |
| `BAMBOO_CSP` | Full Content-Security-Policy header override. |
| `BAMBOO_CSP_CONNECT_SRC` | Just the CSP `connect-src` directive. |
| `BAMBOO_CORS_ALLOW_ORIGINS` | CORS allowlist. |
| `BAMBOO_ENABLE_DEV_ENDPOINTS` | Gate dev-only HTTP endpoints. |
| `BAMBOO_WS_AUTH_DEADLINE_MS` | WS v2 auth handshake timeout. |

**Workspace / paths:**

| Var | Effect |
|---|---|
| `BAMBOO_WORKSPACE_DIR` | Project/workspace directory override. |
| `BAMBOO_WORKSPACE_ROOT` | Root dir for session workspaces (default `{data_dir}/workspaces`). |
| `BAMBOO_WORKSPACE_CONFINE` | `1`/`true`/`yes` forces workspace paths to stay under `BAMBOO_WORKSPACE_ROOT`; implied when that var is set. |
| `BAMBOO_SKILL_MODE` | Active skill mode override. |

**Provider/runtime tuning:**

| Var | Effect |
|---|---|
| `BAMBOO_LLM_MAX_RETRIES` / `BAMBOO_LLM_RETRY_BASE_DELAY_MS` / `BAMBOO_LLM_RETRY_MAX_DELAY_MS` | LLM HTTP request retry policy. |
| `BAMBOO_PROVIDER_TRANSCRIPT_RETENTION` | Optional JSON limits on [historical provider-native replay data](#provider-transcript-retention). |
| `BAMBOO_RESPONSES_DEBUG` / `BAMBOO_RESPONSES_DEBUG_FILE` | Dump raw OpenAI Responses API traffic to a file for debugging. |
| `BAMBOO_PYTHON` | Python interpreter override. |

**Windows-specific:** `BAMBOO_WINDOWS_BASH_PATH`, `BAMBOO_WINDOWS_CMD_TRACE`
(also honors `BODHI_WINDOWS_CMD_TRACE`).

**Secrets / plugins / broker:**

| Var | Effect |
|---|---|
| `BAMBOO_CONFIG_ENCRYPTION_KEY` | Master AES-256 key for at-rest secret encryption — see [Encryption at rest](#encryption-at-rest). |
| `BAMBOO_BROKER_TOKEN` | Auth token for `bamboo broker`/`broker-agent` subcommands. |
| `BAMBOO_PLUGIN_SERVICE_CONFIG` | Config path passed into a plugin service's own subprocess. |
| `BAMBOO_FRONTEND_PACKAGE` | Override the bundled frontend static package path. |

Everything above is read via plain `std::env::var`, so it can also be set
through your process manager / Docker Compose / systemd unit rather than
exported in a shell.

### Provider transcript retention

At startup, set `BAMBOO_PROVIDER_TRANSCRIPT_RETENTION` to a JSON object such as
`{"historical_epochs":2,"retained_groups":128,"compact_json_bytes":262144}`.
All three fields are required and accept nonnegative integers. Leaving the
variable unset disables automatic pruning.

Full session saves and Actor appends that add native groups evict complete
historical epochs, oldest first. `historical_epochs` counts older epochs with
groups. `retained_groups` and `compact_json_bytes` include the active epoch
and the byte limit counts the stored compact JSON, including metadata and
fields preserved by Actor appends. Bamboo keeps the active
epoch whole even when it exceeds either total limit, with no historical groups
retained in that case. The ordinary conversation history remains available.

The session file records the retained epoch boundary across restarts and
configuration changes. Hosts sharing the same store should use the same limits.
`GET /api/v1/metrics/persistence` reports compact footprint samples and
`provider_transcript.retention` counters for pruned epochs, groups, bytes,
the triggering limits, and active-epoch overflow. These fields hold numbers only.

## Editing credentials

The ordinary settings files are editable JSON. Keep the IDs and credential
references in place. Bamboo stores reusable secrets encrypted in
`credentials.json`. See [editing settings files](guides/configuration-application-state.md)
for the file map and recovery steps.

Settings reads return presence or status. For example, a provider instance
has `config.api_key_configured`. A configured key never populates the input.
Use the settings form to replace a key. Leaving a saved field blank keeps
the key. To remove a provider key, disable the instance and select the
clear option before saving. An active default needs a different default
before it can be disabled.

The provider list advertises `provider_credential_actions_v1`. Send changes
in `config.credential_change` for an instance, `credential_change` for a
notification channel or secret environment variable, and the corresponding
named entry in `credential_changes` for MCP and SSH.

| Intent | JSON |
| --- | --- |
| Keep the current secret | `{"action":"keep"}` |
| Replace the secret | `{"action":"replace","value":"<new value>"}` |
| Remove the secret | `{"action":"clear"}` |

Only replacement accepts a value. Omit the provider action on a metadata-only
edit. Keep credentials out of the edit base, logs and browser storage. The
proxy uses the same actions with separate username and password fields.
Legacy inputs remain supported at compatibility boundaries. New clients
must never submit placeholder strings. The explicit CLI secret export
option remains separate from normal settings reads.

## Encryption at rest

Every `*_encrypted` field uses AES-256-GCM (`crates/infra/bamboo-config/src/encryption.rs`);
on disk the ciphertext is stored as `hex(nonce):hex(ciphertext)`, a fresh
random nonce per encryption. The master key is resolved once per process, in
priority order:

1. **`BAMBOO_CONFIG_ENCRYPTION_KEY`** — hex-encoded, must decode to exactly 32
   bytes. Highest priority; use this for reproducible/ephemeral deployments
   (containers, CI) where you manage the key externally.
2. **Key file** `${data_dir}/.bamboo_encryption_key` — hex-encoded 32 bytes,
   written with `0600` permissions atomically on Unix.
3. **Machine-derived key** — SHA-256 of a machine identifier (`/etc/machine-id`
   on Linux, registry `MachineGuid` on Windows, `ioreg IOPlatformUUID` on
   macOS) with domain separation, then **persisted to the key file** so
   subsequent runs don't re-derive it.
4. **Last resort** — cryptographically random 32 bytes, persisted to the key
   file.

**Backup/disaster-recovery implication:** losing the key file on a host with
no stable machine identifier (and no `BAMBOO_CONFIG_ENCRYPTION_KEY` set) makes
every `*_encrypted` field in that data directory permanently undecryptable —
back up `.bamboo_encryption_key` alongside `config.json` if you back up your
Bamboo data directory at all.

## Corrupt-config recovery

If `${data_dir}/config.json` exists but fails to parse, `Config::from_data_dir`
does not crash or silently reset to defaults — it runs a recovery flow
(issue #493 and predecessors), roughly:

1. **Quarantine** the unparseable original by *copying* it to
   `config.json.corrupted.<timestamp>` (the corrupt file is never deleted or
   moved — the original stays at `config.json` untouched).
2. **Recover**, trying strategies in order:
   - **Salvage** — parse the corrupt file as generic JSON and adopt each
     top-level key individually onto the best available baseline, keeping a
     key only if the whole `Config` still deserializes with it applied.
   - **Backup** — if salvage found nothing usable, fall back to
     `config.json.bak`, `.bak.1`, `.bak.2` (newest first; 3 generations are
     kept, rotated on every successful save).
   - **Defaults** — if neither works, a fresh default `Config`.
3. The recovered config is tagged in memory (`recovery_status`, never
   persisted) with which strategy produced it and which fields were salvaged.
4. **The recovered config is never auto-saved.** `Config::save_to_dir` refuses
   to write while recovery is unconfirmed, so the quarantined corrupt original
   on disk is preserved until something explicitly calls
   `Config::confirm_recovery()` / `confirm_recovery_and_save_to_dir()` (the
   settings UI/CLI does this after showing the user what was recovered).

Net effect: a corrupted `config.json` never causes silent data loss — you
always get either your own values back (salvage/backup) or an explicit,
confirmable prompt before anything is overwritten.

### Final-answer evidence check

Set `features.final_evidence_check` to `true` to check a final answer once against
the current request's canonical Tool call/result records. The default is `false`.
The check runs after Gold, Guardian and BeforeFinalize allow completion. It uses
the configured fast provider/model, falling back to the current chat model, and
shares the existing auxiliary concurrency limit, stream deadlines, cancellation
and remaining run token budget. Its reported tokens count toward run usage and
a separate `final_evidence_check` metrics round. No additional work tools run.

When enabled, the engine buffers each response; tool-round text is published
after that response completes, and final text is published after the check. A
revision replaces the candidate in both visible output and canonical history,
and clears the provider-native continuation so the next request uses that same
answer. Disabled runs retain their existing streaming behavior.

`runtime.final_evidence_check` records `supported`, `revised`,
`skipped_no_evidence`, `skipped_budget`, `cancelled` or `failed`. Missing tool
evidence skips the auxiliary call. An invalid verdict, provider failure, budget
rejection or cancellation does not produce a verified completion. The check is
a model judgment over bounded records; it does not certify omitted evidence or
prove that an external operation completed.


## Per-model Vision capability

Provider instances may declare `model_capabilities` in their native configuration
(exposed as `config.model_capabilities` by provider-instance CRUD). Keys are exact,
non-empty model IDs scoped to that instance; they do not admit a runtime model.

```json
{
  "provider_type": "openai",
  "runtime_models": ["image-model", "text-model"],
  "model_capabilities": {
    "image-model": { "supports_vision": true },
    "text-model": { "supports_vision": false }
  }
}
```

Vision is supported by default for new models, old configurations and missing or
null `supports_vision` fields. Only an explicit `false` disables this model in
this provider instance. No provider-wide toggle, model-name inference or migration
overwrites user choices. The settings UI exposes Supports Vision / No Vision for
each admitted model and saves new selections as supported unless opted out.
Null restores the default supported policy through the model-level merge.

`ViewImage` uses the actual provider handle and model of the current round,
including role wrappers and reloaded providers. Explicit No Vision produces a
paired tool error before reading or sending an image, including legacy aliases.
Supported models receive image parts in the next model request. An explicit
Supports Vision override bypasses legacy image fallback rewriting. A separately
configured legacy `hooks.image_fallback` remains an opt-in image transform for
models without an override; it does not declare the model unsupported.
Switching to No Vision while image history remains produces an explicit
model-request error and preserves that history; switch back to a Vision model to
continue. Images are not silently dropped or claimed to have been seen.

The canonical IR request entry and native Anthropic/Gemini serializers (including Bodhi proxy paths) reject tool-image batches exceeding 32 MiB of cumulative encoded image URL bytes before request cloning/serialization. The error is explicit, image history is preserved, and no upstream request is sent; use smaller images or batches. The per-file ViewImage size limit is unchanged.

## Opt-in ACP coding agents

Use `acp_stdio` for a trusted local ACP v1 program. This is the client side.
The `bamboo acp` command serves Bamboo to an editor. Ordinary native Children
stay on the Host.

```json
{
  "externalAgents": {
    "local-review": {
      "agent_id": "local-review",
      "protocol": "acp_stdio",
      "permission_profile": "trusted-acp",
      "worker_bin": "/opt/agents/review-agent",
      "worker_args": ["--stdio"]
    }
  },
  "subagentRouting": {
    "external-notes": {"runtime": "external", "agent_id": "local-review"}
  }
}
```

Choose an unprofiled role. Named profiles requiring a Bamboo context packet
are unsupported. Set the example path and arguments to a program you administer and match the
profile key to its agent ID. Reserve `local-actor` for Bamboo. The program
runs with your OS privileges in the resolved Child workspace. Only enable
it in trusted workspaces. It can use its own tools, settings and credentials
independently of Bamboo. Use an external sandbox when isolation is required.
The client advertises no filesystem or terminal access, cancels all permission
requests and refuses typed read-only jobs, disabled tools and non-default
permission policies. Agents with session modes must support `default`.
The launcher passes only PATH, LANG, temporary directory variables and
SystemRoot. Keep secrets out of arguments. Configure any authentication in
the trusted program itself.

Each turn starts a new process. It sends the latest user text and records a
session ID on success. Subsequent turns require `session/load` on the same
profile and workspace. Replayed output during loading stays out of the new
answer. A failed load ends the turn. The client accepts text responses only,
limits frames to 1 MiB and output to 4 MiB, and stops a turn after ten minutes.
Cancellation sends `session/cancel` when a session is known and stops the
program. On Unix the launcher also terminates its process group.

This profile does not implement the provisioned Claude Code or Codex Worker
contracts. Keep existing executor settings for jobs that require those controls.
