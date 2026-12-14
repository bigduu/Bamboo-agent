"""Launch the pinned Bamboo Linux release over ACP, keeping stdout for JSON-RPC."""

import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import tempfile
from urllib.request import urlopen

VERSION = json.loads(Path(__file__).with_name("harbor-agent.json").read_text())["version"]
# SHA-256 of the decompressed GitHub release executables.
DIGESTS = {
    "x86_64": "fa2d0d626e530f99f2e78fad0c200feedf206509aaff055f3cd0a52632a1a893",
    "aarch64": "d51d93f0a8ff6b1728d5450ad78eb63d84bf7d616196f433c87401fcd853e444",
}


def install(directory: Path) -> Path:
    arch = platform.machine()
    if platform.system() != "Linux" or arch not in DIGESTS:
        raise RuntimeError("Bamboo requires Linux x86_64 or aarch64")
    url = (
        f"https://github.com/bigduu/Bamboo-agent/releases/download/v{VERSION}/"
        f"bamboo-{arch}-unknown-linux-gnu.gz"
    )
    binary = directory / "bamboo"
    with urlopen(url, timeout=120) as response, gzip.GzipFile(fileobj=response) as stream:
        with binary.open("xb") as out:
            shutil.copyfileobj(stream, out)
    with binary.open("rb") as src:
        if hashlib.file_digest(src, "sha256").hexdigest() != DIGESTS[arch]:
            raise RuntimeError("Bamboo release SHA-256 mismatch")
    binary.chmod(0o700)
    return binary


def configure(env: dict[str, str]) -> str:
    model = env.get("ACP_RUNNER_REQUESTED_MODEL") or env.get("BAMBOO_OPENAI_MODEL")
    if not model:
        raise ValueError("Set a Harbor model or BAMBOO_OPENAI_MODEL")
    token = env.pop("HOSTED_INFERENCE_TOKEN", None)
    endpoint = env.pop("HOSTED_INFERENCE_URL", None)
    if token is not None or endpoint is not None:
        if not token or endpoint == "":
            raise ValueError("Invalid hosted inference credentials")
        # A direct hosted token must never inherit a local gateway.
        env.pop("BAMBOO_OPENAI_BASE_URL", None)
        env["BAMBOO_OPENAI_API_KEY"] = token
        if endpoint:
            env["BAMBOO_OPENAI_BASE_URL"] = endpoint
    if not env.get("BAMBOO_OPENAI_API_KEY"):
        raise ValueError("Missing Harbor or Bamboo inference credentials")
    model = model.removeprefix("openai/")
    if "/" in model and not env.get("BAMBOO_OPENAI_BASE_URL"):
        raise ValueError("Set an OpenAI-compatible gateway for provider-qualified models")
    env["BAMBOO_OPENAI_MODEL"] = model
    return model


def main() -> None:
    env = os.environ.copy()
    model = configure(env)
    # Each Harbor sandbox owns the executable and state until teardown.
    root = Path(tempfile.mkdtemp(prefix="bamboo-harbor-"))
    binary = install(root)
    env["BAMBOO_JIANDU_DATA_DIR"] = str(root / "jiandu")
    os.execve(binary, [
        str(binary), "acp", "--data-dir", str(root / "data"),
        "--provider", "openai", "--model", f"openai:{model}",
        "--permission-mode", "auto", "--reasoning-effort", "high",
        "--artifacts-dir", "/logs/agent/bamboo",
    ], env)


if __name__ == "__main__":
    main()
