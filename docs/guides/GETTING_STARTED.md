# Getting started

A first-run walkthrough: install, configure a provider, run one agent turn
three different ways (CLI, HTTP, in-process SDK), then where to go next.

## 1. Install

Download the executable for your platform from the [latest release](https://github.com/bigduu/Bamboo-agent/releases/latest), or install the published crate.

```bash
cargo install bamboo-agent --locked
```

### Build from source

Use Rust 1.97 or newer. Run these commands from the repository root to stage the locked Lotus Next frontend and install Bamboo.

```bash
node scripts/frontend-package.cjs stage
cargo install --path . --locked
```

For an API-only build, set `BAMBOO_FRONTEND_BUILD_MODE=api-only` in your shell before running `cargo build --bin bamboo`. Use `$env:BAMBOO_FRONTEND_BUILD_MODE = "api-only"` in PowerShell. See the [frontend staging script](../../scripts/frontend-package.cjs) for other frontend options.

## 2. Configure a provider

```bash
bamboo init
```

The interactive wizard prompts for a provider (`anthropic`, `openai`, or
`gemini`) and its API key. Scripts can run it non-interactively.

```bash
bamboo init --non-interactive --provider anthropic --api-key "sk-ant-..."
```

This writes `~/.bamboo/config.json` (override with `--data-dir`) and stores
the key **encrypted at rest** (see [encryption at
rest](../config-reference.md#encryption-at-rest)). Verify the install is
sound at any point with:

```bash
bamboo doctor    # checks the selected provider, model, and credential; reports local server reachability
```

### Use a custom gateway

To try a model from a shell or CI job, supply the gateway key, base URL, and
exact model ID in the process environment.

```bash
BAMBOO_OPENAI_API_KEY="$GATEWAY_API_KEY" \
BAMBOO_OPENAI_BASE_URL="https://gateway.example/v1" \
BAMBOO_OPENAI_MODEL="your-model-id" \
  bamboo -p "Reply with OK." --provider openai
```

Switch both the prefix and `--provider` for Anthropic Messages
(`BAMBOO_ANTHROPIC`, `anthropic`) or Gemini
(`BAMBOO_GEMINI`, `gemini`). An env-only setup can be checked with
`BAMBOO_PROVIDER=openai bamboo doctor` after exporting the matching variables.

For repeated local use, save the address and model with `init`. It prompts for
the API key and stores it encrypted.

```bash
bamboo init --provider openai --base-url https://gateway.example/v1 --model your-model-id
bamboo -p "Reply with OK."
```

For several accounts, save each under its own provider instance ID. Select
an admitted model with `bamboo -p "Reply with OK." -m work:your-model-id`.
[Provider configuration and precedence](../config-reference.md#choosing-a-provider-and-model).

## 3. Your first agent turn — three ways

### a) Headless one-shot (fastest way to see it work)

```bash
bamboo -p "List the files here and tell me what this project does."
```

The command starts the agent runtime, runs one turn, prints the result, and
exits. Answer tool or clarification prompts in the same terminal. The
`bamboo respond` command applies to separate runs owned by `bamboo serve`.

For a conversation with follow-up questions, use the web interface from a build
with the frontend. Run `bamboo serve` and open [localhost:9562](http://127.0.0.1:9562).
`bamboo -p "ping" --echo` checks the local transport using an echo executor.
It makes no model calls.

Use `--json` with the full headless command for one terminal `result` object on
stdout.

```bash
bamboo -p "Check the build." --json
printf '%s\n' 'Check the build.' | bamboo -p - --json
```

Use `--stream-json` (or `--raw`) for an NDJSON event stream that ends with the
same `result` object. Choose one output flag per invocation. Both modes write
logs to stderr and preserve the process exit code.

After argument parsing, startup failures also produce a `result` with
`status: "error"` and a null `session_id` when no session was opened. For success
and failure, `result.usage` contains `input_tokens`, `output_tokens` and
`total_tokens` from the engine's run-budget accounting for the root execution
started by this command. The counters include accounted retries and can use
engine estimates if the provider omits usage. Child executions and background
services have separate accounting.
Known pre-execution failures report zero, and a missing execution snapshot
reports `usage: null`.

Use `--artifacts-dir` to keep the run's outputs in a fresh directory.

```bash
bamboo -p "Check the build." --stream-json --artifacts-dir ./evaluation/run-1
```

`run.json` records the run and session IDs, status, resolved model, effective
reasoning and permission settings, configured context and tool policy, and
accounted root usage. The settings are selected fields without credentials.
`trajectory.json` is an [ATIF](https://docs.harborframework.com/agents/atif)
projection of the root turn's saved text messages, reasoning, tool calls, and
tool results. Bamboo checkpoints the prompt at startup and finalizes the saved
trajectory on completion or a handled failure, including its own timeout. Use
a separate output directory for each invocation.

#### Evaluate Bamboo with Harbor

[harbor-bamboo.yaml](../benchmarks/harbor-bamboo.yaml) runs Bamboo with the
generic ACP agent in Harbor 0.28.0. The Docker runner mounts the selected
Linux Bamboo binary and the supplied
[Python ACP dependency constraint](../benchmarks/harbor-acp-constraints.in)
into each agent sandbox. The constraint keeps Harbor's runner on the SDK
version that provides its expected text helper.

1. Use a Linux Bamboo binary with `bamboo acp` for your Docker architecture.
   For a development build, run the following on Linux.

   ```sh
   BAMBOO_FRONTEND_BUILD_MODE=api-only cargo build --locked --release --bin bamboo
   ```

2. In a copy of the YAML file, set the task path, the absolute path to the
   executable and constraint file, the Bamboo version, and the model ID and
   endpoint. Set `BAMBOO_OPENAI_API_KEY` in your shell before starting Harbor. The model
   YAML anchor gives Harbor and Bamboo the same model ID. Set the agent
   command's permission mode and optional `--reasoning-effort`,
   `--skill-mode`, and `--timeout` to suit the task. The template
   uses Bamboo's OpenAI-compatible provider. Configure other Bamboo providers
   with the corresponding provider flag and provider settings.

3. Run the job with your config file.

   ```sh
   uvx --from 'harbor==0.28.0' harbor run --config ./harbor-bamboo.yaml
   ```

Harbor writes the verifier's score in the trial's `result.json` and the
ACP-derived trajectory in `agent/trajectory.json`. Bamboo also writes its
native files at `agent/bamboo/<session>/<prompt>/run.json` and
`agent/bamboo/<session>/<prompt>/trajectory.json`. The native run
report records the settings Bamboo resolved and the usage for that prompt.

`bamboo acp` serves ACP v1 over stdio, with one active prompt per Bamboo
process. It streams assistant text, reasoning and tool calls, and supports
cancellation and consecutive prompts within an ACP session. The process exposes
its configured model to the client. Use Bamboo settings for permissions, skills
and MCP.

[Harbor ACP documentation](https://docs.harborframework.com/agents/acp)

#### Hosted Harbor

Select [Bamboo's ACP source project](../../harbor/harbor-agent.json) using
[Harbor Hub's custom agent configuration](https://docs.harborframework.com/hosted-harbor/custom-agents).
Pin the source to a commit that contains the manifest.

```json
{
  "name": "acp",
  "source": {
    "type": "github",
    "repo": "bigduu/Bamboo-agent",
    "ref": "<commit>",
    "path": "harbor",
    "manifest": "harbor-agent.json"
  },
  "model_name": "openai/<model>"
}
```

Harbor runs the locked Python 3.12 launcher in the sandbox. It downloads the
Linux x86_64 or aarch64 release named in the manifest, verifies its SHA-256,
and starts `bamboo acp` with auto permissions and high reasoning effort.
The source commit selects the launcher. The sandbox needs HTTPS access to
GitHub release assets. Change the manifest version and both digests together
when updating the executable.

Configure a hosted inference secret or relay. Bamboo uses
`HOSTED_INFERENCE_TOKEN` and the optional `HOSTED_INFERENCE_URL`.
Provider-qualified models outside `openai/` require an OpenAI-compatible gateway.
Use `dry_run: true` first. For a single Terminal-Bench 2.1 trial, select
`terminal-bench/terminal-bench-2-1` at revision `6`, set `task_names` to
`["terminal-bench/fix-git"]`, and request one sample.

### b) HTTP server + curl

With the server running, submit a message and observe the resulting turn.

```bash
SID=$(curl -s http://127.0.0.1:9562/api/v1/chat \
  -H 'Content-Type: application/json' \
  -d '{"message":"List the files here and tell me what this project does.","model":"claude-sonnet-4-6"}' \
  | jq -r .session_id)

printf 'Session: %s\n' "$SID"
curl -iNfsS "http://127.0.0.1:9562/api/v1/events/$SID"
```

Chat starts the turn and returns the session ID. A short reply can finish before
the event subscription opens. Read the session's history for the complete reply.

```bash
curl -fsS "http://127.0.0.1:9562/api/v1/sessions/$SID/history" | jq '.messages'
```

Per-turn options and startup receipts are described in the
[API reference](./API.md#create-chat-message).

### c) In-process Rust SDK (no server)

```rust
use bamboo_sdk::agent::{Agent, Session};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let home = dirs::home_dir().unwrap().join(".bamboo");
    let agent = Agent::builder()
        .model("claude-sonnet-4-6")
        .instruction("You are a helpful coding agent.")
        .with_defaults_for_data_dir(home)
        .await?
        .build()?;

    let session = Session::new("demo-session", "claude-sonnet-4-6");
    let mut rx = agent.run_stream(session, "List the files here and tell me what this project does.");
    while let Some(event) = rx.recv().await {
        println!("{event:?}");
    }
    Ok(())
}
```

Runs the exact same agent loop as `bamboo serve`, in your own process — see
[`examples/`](../../examples/) for compiling, runnable versions of this and
several other patterns (streaming real event types instead of `Debug`-printing,
a custom tool, resuming a session, the `ExecuteRequest` escape hatch,
connecting an MCP server).

## 4. What's next

| Want to... | Read |
|---|---|
| Know every `config.json` key | [Configuration reference](../config-reference.md) |
| Drive Bamboo from Telegram/Feishu | [Connect / IM bridge how-to](./CONNECT.md) |
| Install/trust a plugin (e.g. Nova) | [Plugins how-to](./PLUGINS.md) |
| Run it as a long-lived server | [Deploy how-to](./DEPLOY.md) |
| Embed the agent loop in your own Rust app | [`examples/`](../../examples/), the [README integration links](../../README.md#build-with-bamboo) |
| See the full HTTP/SSE API | [`docs/guides/API.md`](./API.md) |
| Upgrade across a breaking change | [`docs/guides/MIGRATION_GUIDE.md`](./MIGRATION_GUIDE.md) |
| Understand the crate layout / architecture | [`docs/README.md`](../README.md) |
