"""Run the Rust Worker test through the trusted ACP package and bundled CLI.

Pass the absolute bamboo_agent lib-test binary and the adapter .bin directory.
No account credentials are used. See the executor guides for prerequisites.
"""
import asyncio
import os
from pathlib import Path
import signal
import sys
import tempfile

from client import environment
from provider import Provider


async def exercise(binary, adapters, home, p, case):
    workspace = home / "workspace"
    workspace.mkdir(exist_ok=True)
    (home / "tmp").mkdir(exist_ok=True)
    env = environment(home, p)
    env.update(PATH=str(adapters) + os.pathsep + env["PATH"], CASE=case,
               BAMBOO_ACP_FIXTURE="loopback", RUST_MIN_STACK="8388608")
    marker = workspace / "approved"
    if case == "missing":
        import json
        import uuid
        path, = (home / "state").glob("acp-*.json")
        state = json.loads(path.read_text())
        state["sessionId"] = str(uuid.uuid4())
        path.write_text(json.dumps(state))
    p.accepted.clear()
    p.reply = "acknowledged " + case
    p.revoked = case == "revoked"
    if case in ("allow", "deny", "readonly"):
        p.tool = "Write", dict(file_path=str(marker.resolve()), content="permitted")
    if case == "cancel":
        p.hold = asyncio.Event()
    proc = await asyncio.create_subprocess_exec(
        str(binary), "--ignored", "--exact", "acp_worker::tests::real_worker",
        env=env, cwd=workspace, start_new_session=True, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT)
    try:
        if p.hold:
            await asyncio.wait_for(p.hold.wait(), 30)
            (workspace / "waiting").touch()
        out, _ = await asyncio.wait_for(proc.communicate(), 60)
        if proc.returncode or b"1 passed" not in out or p.key.encode() in out:
            print(out.replace(p.key.encode(), b"[redacted]").decode(errors="replace")[-1200:])
            raise RuntimeError("Rust Worker failed", case)
    finally:
        if proc.returncode is None:
            os.killpg(proc.pid, signal.SIGKILL)
            await proc.wait()
    if case == "revoked":
        if not p.denied:
            raise RuntimeError("missing revoked request")
    elif not p.accepted or p.tool:
        raise RuntimeError("missing provider request")
    if case == "missing" and "fallback" not in str(p.accepted):
        raise RuntimeError("lost prior history on missing transcript")
    if case == "resume" and "acknowledged first" not in str(p.accepted):
        raise RuntimeError("history not restored")
    if marker.exists() != (case == "allow"):
        raise RuntimeError("approval effect mismatch")
    if marker.exists():
        marker.unlink()
    print(p.agent, case, "passed", flush=True)


async def run(binary, adapters):
    with tempfile.TemporaryDirectory() as temp:
        async with Provider("claude") as p:
            for case in ("first", "resume", "missing", "deny", "allow", "readonly", "revoked", "cancel"):
                await exercise(binary, adapters, Path(temp).resolve(), p, case)


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()))
