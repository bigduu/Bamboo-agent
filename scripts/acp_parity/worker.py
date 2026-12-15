"""Run the Rust Worker test through the trusted ACP package and bundled CLI.

Pass the absolute bamboo_agent lib-test binary and the adapter .bin directory
or --managed to test first-use downloads followed by offline activation.
No account credentials are used. See the executor guides for prerequisites.
"""
import asyncio
import os
from pathlib import Path
import signal
import secrets
import shlex
import shutil
import sys
import tempfile

from client import environment
from provider import Provider
from permissions import operation


async def exercise(binary, adapters, home, p, case, mode, helper, data):
    workspace = home / "workspace"
    workspace.mkdir(exist_ok=True)
    (home / "tmp").mkdir(exist_ok=True)
    p.key = secrets.token_hex(24)
    env = environment(home, p)
    env["WORKER_MODE"] = mode
    env["BAMBOO_ACP_OFFLINE"] = "1"
    if helper:
        env.update(BAMBOO_ACP_TEST_HELPER=str(helper), FIXTURE_URL=p.url + "/v1")
    env.update(PATH=str(adapters) + os.pathsep + env["PATH"], CASE=case,
               BAMBOO_ACP_FIXTURE="loopback", RUST_MIN_STACK="8388608")
    cold = data is not None and case == "first" and mode != "app_server"
    if data is not None:
        env.update(PATH="/usr/bin:/bin", BAMBOO_DATA_DIR=str(data),
                   BAMBOO_ACP_OFFLINE="0" if cold or case == "cancel-install" else "1",
                   BAMBOO_ACP_TEST_COLD=str(int(cold)))
        for program in ("codex", "codex-acp", "claude-agent-acp"):
            if shutil.which(program, path=env["PATH"]):
                raise RuntimeError("expected a clean system PATH", program)
    marker = workspace / "approved"
    observed = asyncio.Event()
    server = None
    if case == "api-key":
        env.update(OPENAI_API_KEY=p.key, BAMBOO_ACP_TEST_API_URL=p.url + "/v1")
    if case.startswith("inherit-"):
        inherited = home / ".codex"
        inherited.mkdir(exist_ok=True)
        config = ('model_provider="fixture"\n[model_providers.fixture]\n'
                  f'name="fixture"\nbase_url="{p.url}/v1"\nwire_api="responses"\n'
                  'env_key="BAMBOO_TEST_TOKEN"\n')
        (inherited / "config.toml").write_text(config)

        async def observe(reader, writer):
            observed.set()
            writer.close()

        server = await asyncio.start_server(observe, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        p.tool = "exec_command", dict(cmd=f"curl -q -m 2 http://127.0.0.1:{port}/", login=False)
    if case == "missing":
        import json
        import uuid
        path, = (home / "state").glob("acp-*.json")
        state = json.loads(path.read_text())
        state["sessionId"] = str(uuid.uuid4())
        path.write_text(json.dumps(state))
    p.commentary = case == "workspace"
    p.accepted.clear()
    p.reply = "acknowledged " + case
    p.revoked = case == "revoked"
    if case in ("allow", "deny", "readonly", "workspace"):
        p.tool = operation(p.agent, marker.resolve(), "permitted")
        if p.agent == "codex" and case in ("workspace", "readonly"):
            p.tool = "exec_command", dict(cmd="printf permitted > " + shlex.quote(str(marker)),
                                          login=False)
    if case.startswith("patch-"):
        p.tool = "exec_command", dict(cmd="apply_patch <<'PATCH'\n*** Begin Patch\n"
                                     "*** Add File: approved\n+permitted\n*** End Patch\nPATCH",
                                     login=False)
    p.hold = None
    if case in ("cancel","steer"):
        (workspace / "waiting").unlink(missing_ok=True)
        p.hold = asyncio.Event()
    proc = await asyncio.create_subprocess_exec(
        str(binary), "--ignored", "--exact", "acp_worker::tests::real_worker",
        env=env, cwd=workspace, start_new_session=True, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT)
    try:
        if p.hold:
            await asyncio.wait_for(p.hold.wait(), 55)
            (workspace / "waiting").touch()
        out, _ = await asyncio.wait_for(proc.communicate(), 4000 if cold else 60)
        if proc.returncode or b"1 passed" not in out or p.key.encode() in out:
            print(out.replace(p.key.encode(), b"[redacted]").decode(errors="replace")[-1200:])
            raise RuntimeError("Rust Worker failed", case)
    finally:
        if server:
            server.close()
            await server.wait_closed()
        if proc.returncode is None:
            os.killpg(proc.pid, signal.SIGKILL)
            await proc.wait()
    if case == "cancel-install":
        assert not p.accepted and not p.denied
        print(mode, case, "passed", flush=True)
        return
    if cold:
        store = data / "acp-adapters"
        expected = {"claude-agent-acp"}
        if mode == "exec":
            expected.add("codex-acp")
        assert {p.name for p in store.iterdir()} == expected
    if server:
        if observed.is_set() != (case == "inherit-network"):
            raise RuntimeError("inherited network policy mismatch")
        if (inherited / "config.toml").read_text() != config:
            raise RuntimeError("inherited config changed")
    if list((home / "state").rglob("auth.json")):
        raise RuntimeError("login persisted in isolated home")
    if case == "revoked":
        if not p.denied:
            raise RuntimeError("missing revoked request")
    elif not p.accepted or p.tool:
        raise RuntimeError("missing provider request")
    if p.agent == "codex" and case in ("first", "resume", "missing") and len(p.accepted) != 1:
        raise RuntimeError("unexpected extra model request", case, len(p.accepted))
    if case == "missing" and "fallback" not in str(p.accepted):
        raise RuntimeError("lost prior history on missing transcript")
    if case == "resume" and "acknowledged first" not in str(p.accepted):
        raise RuntimeError("history not restored")
    if marker.exists() != (case in ("allow", "workspace", "patch-allow")):
        raise RuntimeError("approval effect mismatch")
    if marker.exists():
        if marker.read_text().strip() != "permitted":
            raise RuntimeError("wrong operation executed")
        marker.unlink()
    if any(p.key.encode() in f.read_bytes() for f in (home / "state").rglob("*")
           if f.is_file() and f.stat().st_size < 4 * 1024 * 1024):
        raise RuntimeError("credential persisted after activation")
    print(mode, case, "passed", flush=True)


async def run(binary, adapters, mode, helper, data):
    cases = ["first", "resume", "missing", "readonly", "revoked", "cancel"]
    if mode != "exec":
        cases[3:3] = ["deny", "allow"]
    if mode == "app_server":
        cases[3:3] = ["patch-deny", "patch-allow"]
        cases.append("steer")
    if mode != "claude":
        cases[3:3] = ["workspace", "api-key", "custom", "inherit-off", "inherit-network"]
    with tempfile.TemporaryDirectory() as temp:
        async with Provider("claude" if mode == "claude" else "codex") as p:
            if data is not None and mode != "app_server":
                import fcntl
                package = "claude-agent-acp" if mode == "claude" else "codex-acp"
                root = data / "acp-adapters" / package
                root.mkdir(parents=True)
                with (root / ".install.lock").open("w") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    await exercise(binary, adapters, Path(temp).resolve(), p,
                                   "cancel-install", mode, helper, data)
                    assert list(root.iterdir()) == [Path(lock.name)]
            for case in cases:
                await exercise(binary, adapters, Path(temp).resolve(), p, case, mode, helper, data)


if __name__ == "__main__":
    helper = Path(sys.argv[3]).resolve() if len(sys.argv) > 3 else None
    managed = sys.argv[2] == "--managed"
    with tempfile.TemporaryDirectory() as cache:
        data = Path(cache).resolve() if managed else None
        adapters = Path("/usr/bin") if managed else Path(sys.argv[2]).resolve()
        for mode in (["claude", "exec", "app_server"] if helper else ["claude"]):
            asyncio.run(run(Path(sys.argv[1]).resolve(), adapters, mode, helper, data))
