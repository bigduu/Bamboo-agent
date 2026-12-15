# Claude Code over ACP

Bamboo [prepares the adapter automatically](config-reference.md#managed-worker-adapters)
on first use. The qualified `@agentclientprotocol/claude-agent-acp@0.117.1`
includes a Claude CLI. An explicit
`claude_code_binary` overrides the bundled CLI via `CLAUDE_CODE_EXECUTABLE`.
The Worker and broker select the ACP profile using the existing
`subagents.executor = "claude_code"` wire setting. The adapter runs with Worker
OS privileges. Never expose an untrusted adapter on the PATH.

The Worker verifies the adapter identity and qualified version during
initialization. Provisioning failures, version drift, unsupported modes, invalid
session bindings and ambiguous load errors stop execution. If a load returns
a missing-transcript error naming the requested ID, the Worker starts one new
session with bounded history before submitting any prompt. A fresh activation clears
the ACP binding. When history exists without an ACP session, including the
first activation after upgrade, the Worker uses the bounded Bamboo history.
Subsequent activations use session/load in a new process. Store the Worker
state directory and the Claude transcript directory on persistent storage.

Default runs isolate user settings and select project settings. The Worker
passes only HOME, PATH, SHELL, TERM, LANG, LC_*, TMPDIR, USER and LOGNAME plus
explicitly configured variables. Forwarding ANTHROPIC_API_KEY opts into API
billing. Otherwise the SDK uses its configured login. Tool approval requests
may receive a single-use decision from the parent. Missing or invalid
decisions fail closed. The dontAsk setting uses default mode with approvals
disabled. Typed read-only forces plan mode, no settings sources, a positive
Read/Glob/Grep list and explicit mutation and MCP denies.

Run `cargo test --locked --lib -p bamboo-agent --no-run` to find the test
executable. Pass its absolute path and the adapter bin directory to
`python3 scripts/acp_parity/worker.py`. This starts a local model fixture and
exercises the Worker implementation. The separate manual account tests are
ignored by default.

## ACP adapter qualification

Run the permission, sandbox, recovery and cancellation checks with both
trusted adapters on PATH. The Codex Worker guide also covers the integrated
[Worker tests](codex-executor.md#verification).

```sh
for check in permissions sandbox resume cancel; do
  python3 "scripts/acp_parity/$check.py" claude "$(command -v claude-agent-acp)"
  python3 "scripts/acp_parity/$check.py" codex "$(command -v codex-acp)"
done
```

Run these opt-in checks on POSIX with Python 3.9+ and trusted executables.
We tested Node 26, @agentclientprotocol/claude-agent-acp 0.117.1 and
@agentclientprotocol/codex-acp 2.14.1. Install them in a disposable directory.
Use absolute paths. The adapters start real CLI processes with your OS privileges.
Use an isolated test account when system credential stores are present.
Temporary homes and an environment allowlist do not provide an OS sandbox or
prevent unrelated adapter network traffic.

```sh
python3 scripts/acp_parity/auth.py claude /path/to/claude-agent-acp
python3 scripts/acp_parity/auth.py codex /path/to/codex-acp
python3 scripts/probe-acp.py /path/to/codex-acp
```

The first two commands send synthetic prompts to real adapters configured for
a loopback model server. The server requires a freshly generated credential and
returns an unpredictable marker. The client verifies the prompt reached the
server, the marker reached ACP, and revocation produces an authentication error.
For Codex it also changes the command-backed credential between two turns of
the same session. The test uses a private file and cat in place of the Bamboo
token helper. The last command checks the empty-home case separately. Expect
a nonzero exit and session/new error -32000 from this Codex version.

These tests exercise adapters directly. They do not validate paid accounts,
subscription billing, Keychain access, or the Bamboo Worker integration.
