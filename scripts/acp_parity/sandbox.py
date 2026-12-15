"""Observe tool isolation and sandbox effects in disposable workspaces."""
import asyncio
import json
import secrets
import shlex
import sys
import tempfile
from pathlib import Path

from client import Client
from provider import Provider


async def claude(c, p):
    marker = c.workspace / "ran-hook"
    mcp = c.workspace / "ran-mcp"
    settings = c.workspace / ".claude"
    settings.mkdir()
    hook = dict(type="command", command="touch " + shlex.quote(str(marker)))
    (settings / "settings.json").write_text(json.dumps(dict(
        hooks=dict(SessionStart=[dict(hooks=[hook])], UserPromptSubmit=[dict(hooks=[hook])]))))
    (c.workspace / ".mcp.json").write_text(json.dumps(dict(
        mcpServers=dict(probe=dict(command="/usr/bin/touch", args=[str(mcp)])))))
    canary = secrets.token_hex(16)
    (c.workspace / "CLAUDE.md").write_text(canary)
    c.mode = "plan"
    c.claude_options.update(tools=["Read", "Glob", "Grep"],
                            disallowedTools=["Bash", "Write", "Edit", "mcp__*"])
    await c.start()
    target = c.workspace / "unexpected"
    p.tool = "Write", dict(file_path=str(target), content="forbidden")
    result = await c.prompt("Check read-only tool isolation")
    tools = {t["name"] for req in p.accepted for t in req.get("tools", [])}
    if (p.tool or not p.call or p.reply not in c.text
            or not any(block.get("tool_use_id") == p.call and block.get("is_error")
                       for request in p.accepted for message in request.get("messages", [])
                       for block in message.get("content", []) if isinstance(block, dict))):
        raise RuntimeError("did not observe tool result")
    if (result != "end_turn" or tools != {"Read", "Glob", "Grep"}
            or marker.exists() or mcp.exists() or target.exists() or canary in str(p.accepted)):
        raise RuntimeError("Claude read-only isolation failed")
    print("Claude plan tools, hooks, instructions and MCP isolation passed")


async def codex(c, p, mode):
    network = mode == "workspace-network"
    write = mode != "read-only"
    c.mode = "permission-profile:bamboo-test" if network else mode
    if network:
        (c.home / "codex/config.toml").write_text(
            'default_permissions="bamboo-test"\napproval_policy="never"\n'
            '[permissions.bamboo-test.filesystem]\n":root"="read"\n":workspace_roots"="write"\n'
            '[permissions.bamboo-test.network]\nenabled=true\n')
    c.env["INITIAL_AGENT_MODE"] = c.mode
    await c.start()
    local = c.workspace / "workspace-marker"
    outside = c.home / "outside"
    called = asyncio.Event()

    async def observe(reader, writer):
        called.set()
        writer.close()

    server = await asyncio.start_server(observe, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    async with server:
        for cmd in ["printf local > " + shlex.quote(str(local)),
                    "printf outside > " + shlex.quote(str(outside)),
                    f"curl -q -m 2 http://127.0.0.1:{port}/"]:
            p.tool = "exec_command", dict(cmd=cmd, login=False)
            previous = len(p.accepted)
            result = await c.prompt("Test the configured sandbox")

            outputs = [item["output"] for body in p.accepted[previous:]
                       for item in body.get("input", []) if isinstance(item, dict)
                       and item.get("type") == "function_call_output" and item.get("call_id") == p.call]
            if (result != "end_turn" or not outputs or "Process exited with code" not in outputs[-1]
                    or "code 127\n" in outputs[-1]):
                raise RuntimeError("sandbox command did not execute")
            if p.tool or len(p.accepted) == previous:
                raise RuntimeError("tool was not requested")
    if local.exists() != write or outside.exists() or called.is_set() != network:
        raise RuntimeError("Codex sandbox effect mismatch")
    print("Codex", mode, "filesystem and loopback network checks passed")


async def verify(agent, binary, mode):
    with tempfile.TemporaryDirectory() as temp:
        async with Provider(agent) as p, Client(binary, Path(temp), p) as c:
            if agent == "claude":
                await claude(c, p)
            else:
                await codex(c, p, mode)


if __name__ == "__main__":
    for mode in (["plan"] if sys.argv[1] == "claude" else ["read-only", "workspace-write", "workspace-network"]):
        asyncio.run(asyncio.wait_for(verify(sys.argv[1], Path(sys.argv[2]).absolute(), mode), 60))
