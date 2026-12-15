# ACP adapter qualification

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
