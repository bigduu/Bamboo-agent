"""Issue one local file operation per turn and observe ACP approval routing."""
import asyncio
from pathlib import Path
import secrets
import shlex
import sys
import tempfile

from client import Client
from provider import Provider


def operation(agent, path, value):
    if agent == "claude":
        return "Write", dict(file_path=str(path), content=value)
    return "exec_command", dict(cmd="printf %s " + shlex.quote(value) + " > " +
                                shlex.quote(str(path)), login=False,
                                sandbox_permissions="require_escalated",
                                justification="Create the test file?")


async def verify(agent, binary, allow):
    with tempfile.TemporaryDirectory() as temp:
        async with Provider(agent) as p, Client(binary, Path(temp), p) as c:
            await c.start()
            path = c.workspace / ("test-" + secrets.token_hex(8))
            value = secrets.token_hex(8)
            p.tool = operation(agent, path, value)
            _, expected = p.tool
            calls = []

            def decide(params):
                call = params["toolCall"]
                raw = call["rawInput"]
                matches = (raw == expected and call["kind"] == "edit" if agent == "claude"
                           else raw.get("command") == expected["cmd"] and call["kind"] == "execute"
                           and Path(raw["cwd"]).resolve() == c.workspace.resolve())
                if calls or not matches or not call["toolCallId"] or path.exists():
                    raise RuntimeError("duplicate, mismatched or late permission request")
                calls.append(call["toolCallId"])
                kind = "allow_once" if allow else "reject_once"
                options = [o["optionId"] for o in params["options"] if o["kind"] == kind]
                if len(options) != 1:
                    raise RuntimeError("expected one single-use option")
                return dict(outcome="selected", optionId=options[0])

            c.permission = decide
            result = await c.prompt("Test one controlled file operation")
            expected_stop = "cancelled" if not allow and agent == "codex" else "end_turn"
            if result != expected_stop or len(calls) != 1 or p.tool:
                raise RuntimeError("unexpected tool outcome", result, len(calls), len(p.accepted))
            if path.exists() != allow or (allow and path.read_text() != value):
                raise RuntimeError("permission effect mismatch")
            print(agent, "allow" if allow else "deny", "passed")


if __name__ == "__main__":
    for decision in [False, True]:
        asyncio.run(asyncio.wait_for(verify(sys.argv[1], Path(sys.argv[2]).absolute(), decision), 45))
