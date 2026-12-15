# Codex over ACP

Bamboo [prepares the runtime automatically](config-reference.md#managed-worker-adapters)
on first use. The managed set includes `@agentclientprotocol/codex-acp@2.14.1`,
Node and Codex CLI 0.177.4.
`codex_binary` selects the CLI, and `codex_model` selects the model. The
settings Detect action and Worker check the CLI version and app-server stdio
capabilities. Detection alone does not test the adapter or login. The Worker
checks the ACP v1 peer identity, exact adapter version and requested mode
before submitting a prompt. An adapter runs with the Worker's OS privileges.

Both Worker and broker use the existing `subagents.executor = "codex"` setting.
Each activation creates a new ACP process. The adapter owns all communication
with Codex. Existing mode values select the approval behavior.

| Mode | Behavior |
|---|---|
| `exec` (default) | Non-interactive, with `never` or `on-failure`. No escalated operation can receive a parent grant. |
| `app_server` | Interactive, with `on-request`. Session restrictions can suppress approval prompts. |

## Permissions and lifecycle

Bamboo sends command details or the matching file diffs to the Host approval
bridge. A decision applies once, to the current session and call. Missing
bridges, timeouts, ambiguous choices, unexpected tool types and incomplete
file changes fail closed. Rejection selects `decline` when available.
When the adapter offers only `cancel` for rejection, including file edits,
the Worker reports cancellation and emits no successful completion.

Plan forces read-only with networking off. Auto approval never widens the
configured sandbox. Workspace write allows network access only when
`codex_network_access` is enabled. Danger mode requires live bypass,
`codex_allow_danger_bypass` and a non-root Worker. Rejected danger requests
fall back to a sandbox with a warning. Explicit deny rules that cannot be
represented stop execution. Managed homes with unexpected rules are rejected.

Session state is scoped to the logical child, workspace, profile, model and
provider binding. A new task clears the matching binding. Restoring a session
uses `session/load` without duplicating old output. If only Bamboo history is
available after an upgrade, the Worker supplies bounded history. A missing
transcript identified by the adapter also allows one fresh session. Other
load errors stop the activation.

Steering uses the adapter's `_session/steering` extension with
`promptRequired`. Only the running turn can accept the instruction. The UI
receives streaming messages and notices. The parent gets the last Codex
message and usage. Cancellation requests `session/cancel` and tears down the
process tree on Unix. The Worker keeps no warm Codex process between turns.

## Authentication and billing

| Mode | Credential source | Billing and storage |
|---|---|---|
| `bamboo` (default) | Parent issues a per-run credential. Codex reads it through the Bamboo token helper. | Parent provider. Private temporary token file removed when the activation ends. |
| `custom` | Referenced provider key in the child environment. | Configured Responses endpoint. |
| `api_key` | Explicitly forwarded `OPENAI_API_KEY`. | OpenAI Responses API. No persisted login. |
| `inherit` | Codex uses the user's default login and configuration. | User's account and settings. Bamboo supplies permission overrides at startup without rewriting user configuration. |

The first three modes use separate managed Codex homes. Only trusted
adapters and CLI installations should receive credentials. The inherited
mode explicitly opts into user configuration. Changing authentication
mode starts a new session binding.

### Examples

Recommended parent-routed mode (also the default when the mode is absent):

```json
{
  "subagents": {
    "executor": "codex",
    "codex_auth_mode": "bamboo",
    "codex_model": "gpt-5.4"
  }
}
```

Interactive parent approval relay:

```json
{
  "subagents": {
    "executor": "codex",
    "codex_mode": "app_server",
    "codex_approval_policy": "on-request",
    "codex_auth_mode": "bamboo"
  }
}
```

Use the logged-in user's subscription and personal Codex configuration:

```json
{
  "subagents": {
    "executor": "codex",
    "codex_auth_mode": "inherit"
  }
}
```

Isolated OpenAI API-key billing requires the explicit forwarding opt-in:

```json
{
  "subagents": {
    "executor": "codex",
    "codex_auth_mode": "api_key",
    "codex_forward_env": ["OPENAI_API_KEY"]
  }
}
```

Custom provider credentials use an existing Bamboo credential reference:

```json
{
  "subagents": {
    "executor": "codex",
    "codex_auth_mode": "custom",
    "codex_base_url": "https://provider.example/v1",
    "codex_wire_api": "responses",
    "codex_provider_key_ref": "provider.openai.api_key"
  }
}
```

`codex_base_url` must be an absolute HTTP(S) URL without embedded credentials,
query parameters, or a fragment. It and `codex_provider_key_ref` are valid only
in `custom` mode. `OPENAI_API_KEY` is valid in `codex_forward_env` only in
`api_key` mode. Unknown modes and wire protocols fail settings validation.

## Bamboo-as-provider token and observability

The parent actor runner mints a token at the activation boundary, not when a
warm worker is provisioned. The token travels only in `RunSpec.secrets`, whose
debug representation is redacted. A drop guard revokes it after success,
error, cancellation, dispatch failure, or retry exhaustion.

The HTTP gate recognizes `bcx1_` credentials before the ordinary loopback
bypass. A valid token may call only `/openai/v1/responses` and
`/openai/v1/models`; revoked, expired, or out-of-scope credentials return 401
even from `127.0.0.1`. The bound child session becomes the upstream
`LLMRequestOptions.session_id`, while the normal OpenAI-compat forward metrics
record the request and outcome in the parent.

## Verification

On POSIX, run the [adapter probes](claude-code-executor.md#acp-adapter-qualification)
with isolated homes, synthetic credentials and loopback endpoints. Build
the Bamboo executable and lib-test binary from the same revision.

```sh
cargo test --locked -p bamboo-agent --lib --test e2e_codex_cli_manual --no-run
python3 scripts/acp_parity/install.py "$BAMBOO_BINARY"
python3 scripts/acp_parity/worker.py "$LIB_TEST_BINARY" --managed "$BAMBOO_BINARY"
cargo test --locked -p bamboo-server --lib live_bamboo_codex_completes_records_metrics_and_rejects_revoked_token -- --ignored
```

Use absolute paths to the lib-test executable printed by Cargo and the matching
Bamboo binary. These opt-in tests download real packages into temporary storage.
The installer test checks contention, offline use and repair. The managed Worker
test allows downloads only on first activation of each adapter. To test external
tools, replace `--managed` with the absolute directory containing both adapters
and the Codex CLI.
The Worker checks exercise Claude and both Codex modes. They include API-key
routing to a local test endpoint, a fake inherited home, command-backed
token rotation, real file and network effects, recovery and cancellation.
They do not exercise personal Keychain access, account billing or paid model
calls. The separate ignored `e2e_codex_*_manual` tests require a real login
and may incur usage charges.
