"""Opt-in POSIX lifecycle check. Run with the path to a built Bamboo binary.

Downloads the real pinned runtimes into a disposable data directory. Uses
neither user credentials nor an existing installation.
"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import tempfile


def exercise(binary, home):
    env = dict(HOME=str(home), PATH="/usr/bin:/bin", BAMBOO_DATA_DIR=str(home / "default"))
    data = home / "private data"

    def invoke(*args, offline=False, missing=False):
        result = subprocess.run(
            [binary, "acp-adapters", *args, "--data-dir", data],
            env=dict(env, BAMBOO_ACP_OFFLINE=str(int(offline))),
            cwd=home, capture_output=True, text=True, timeout=7500)
        if missing:
            assert result.returncode and "BAMBOO_ACP_OFFLINE" in result.stderr, result
            return
        if result.returncode:
            raise RuntimeError(result.stderr)
        return {s["adapter"]: s for s in json.loads(result.stdout)}

    assert all(not s["ready"] for s in invoke("status").values())
    invoke("install", "all", offline=True, missing=True)
    assert not (data / "acp-adapters").exists()
    print("read-only status and offline miss passed", flush=True)
    with ThreadPoolExecutor(max_workers=3) as pool:
        first, second, other = pool.map(lambda a: invoke("install", a),
                                         ["codex", "codex", "claude"])
    assert first == second
    ready = {**first, **other}
    assert set(ready) == {"claude", "codex"}
    assert invoke("status", offline=True) == ready == invoke("install", "all", offline=True)
    for adapter, item in ready.items():
        assert item["ready"] and item["source"] == "managed"
        assert item["required"] == item["detected"]
        assert data in Path(item["managed_dir"]).parents
        version = subprocess.check_output([item["cli"], "--version"], cwd=home, env=env,
                                          timeout=60, text=True)
        print(adapter, item["required"], version.strip(), flush=True)
    print("concurrent install and offline reuse passed", flush=True)
    root = Path(ready["codex"]["managed_dir"])
    entry = root / "codex-acp.mjs"
    expected = entry.read_bytes()
    entry.write_bytes(b"damaged")
    assert not invoke("status")["codex"]["ready"]
    invoke("install", "codex", offline=True, missing=True)
    assert invoke("install", "codex") == first
    assert entry.read_bytes() == expected
    assert invoke("status", offline=True) == ready
    assert not (home / "default" / "acp-adapters").exists()
    print("corruption detection and repair passed")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        exercise(Path(sys.argv[1]).resolve(), Path(temp).resolve())
