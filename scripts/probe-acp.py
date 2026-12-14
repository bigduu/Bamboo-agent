"""Inspect ACP v1 session setup without sending prompts or credentials.

Run only with a trusted, locally installed adapter. The temporary workspace and
empty home isolate the probe's settings. They do not sandbox the executable.
"""

import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import tempfile


async def request(process, number, method, params):
    frame = dict(jsonrpc="2.0", id=number, method=method, params=params)
    process.stdin.write(json.dumps(frame).encode() + b"\n")
    await process.stdin.drain()
    while True:
        line = await process.stdout.readline()
        if not line:
            raise RuntimeError("adapter closed its output")
        reply = json.loads(line)
        if reply.get("jsonrpc") != "2.0":
            raise RuntimeError("invalid JSON-RPC response")
        if "method" in reply:
            if "id" in reply:
                raise RuntimeError("unexpected server request during setup")
            continue
        if reply.get("id") != number:
            raise RuntimeError("uncorrelated JSON-RPC response")
        if "error" in reply:
            raise RuntimeError(f"{method} failed with code {reply['error'].get('code')}")
        return reply["result"]


async def inspect_session(process, workspace, evidence):
    init = await request(process, 1, "initialize", dict(protocolVersion=1, clientCapabilities={}))
    if init["protocolVersion"] != 1:
        raise RuntimeError("unsupported protocol")
    info = init.get("agentInfo", {})
    caps = init.get("agentCapabilities", {})
    evidence.update(agent=info.get("name"), version=info.get("version"),
                    supports_load=caps.get("loadSession") is True)
    result = await request(process, 2, "session/new", dict(cwd=str(workspace), mcpServers=[]))
    session = result["sessionId"]
    if not isinstance(session, str) or not session.strip():
        raise RuntimeError("invalid session identity")
    modes = result.get("modes") or {}
    evidence["initial_mode"] = modes.get("currentModeId")
    evidence["modes"] = [m["id"] for m in modes.get("availableModes", [])]
    if modes and evidence["initial_mode"] != "default":
        if "default" not in evidence["modes"]:
            raise RuntimeError("default permission mode unavailable")
        await request(process, 3, "session/set_mode", dict(sessionId=session, modeId="default"))
        evidence["default_mode_acknowledged"] = True
    evidence["session_setup"] = "passed"


async def probe(command, home):
    workspace = home / "workspace"
    workspace.mkdir()
    (home / "codex").mkdir()
    env = {key: os.environ[key] for key in ("PATH", "LANG") if key in os.environ}
    env.update(HOME=str(home), TMPDIR=str(home), CODEX_HOME=str(home / "codex"),
               CLAUDE_CONFIG_DIR=str(home / "claude"),
               DISABLE_TELEMETRY="1", DISABLE_ERROR_REPORTING="1")
    process = await asyncio.create_subprocess_exec(
        *command, cwd=workspace, env=env, start_new_session=True,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, limit=1024 * 1024)
    evidence = {"session_setup": "failed", "prompt_sent": False, "executor_parity": "unverified"}
    try:
        await asyncio.wait_for(inspect_session(process, workspace, evidence), 45)
    except (RuntimeError, asyncio.TimeoutError, BrokenPipeError) as exc:
        evidence["failure"] = str(exc) or type(exc).__name__
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await process.wait()
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="+")
    args = parser.parse_args()
    if os.name != "posix" or not Path(args.command[0]).is_absolute():
        parser.error("use an absolute path to a trusted executable on a POSIX host")
    with tempfile.TemporaryDirectory() as temporary:
        report = asyncio.run(probe(args.command, Path(temporary)))
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["session_setup"] == "passed" else 1)
