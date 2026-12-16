#!/usr/bin/env python3
"""Stage the pinned signed Jiandu plugin for memory integration tests.

Requires Python 3, curl and OpenSSL 3 or newer (set OPENSSL if needed).
Locally, set BAMBOO_TEST_JIANDU_PLUGIN to the absolute path printed on stdout.
Only the executable goes under target/. This never starts it or opens a store.
"""

import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = ROOT / "crates/infra/bamboo-memory/src/official-jiandu.json"
BASE = "https://registry.npmjs.org/@bigduu/jiandu-plugin/-"
TARGETS = {
    "Darwin": ("macos", "jiandu"),
    "Linux": ("linux", "jiandu"),
    "Windows": ("windows", "jiandu.exe"),
}


def checked(data, expected, label):
    if not data or hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"unexpected Jiandu {label} digest")
    return data


def fetch(url):
    # Each retry gets a fresh stdout pipe so a partial transfer cannot be
    # concatenated with the next response.
    for attempt in range(3):
        try:
            return subprocess.run(
                ["curl", "--disable", "--fail", "--silent", "--show-error",
                 "--proto", "=https", "--max-time", "45", "--max-filesize", "67108864", url],
                stdout=subprocess.PIPE, timeout=50, check=True,
            ).stdout
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def verify_signature(data, signature, directory):
    # Reuse Bamboo's reviewed key, never a key supplied with the download.
    source = (ROOT / "crates/infra/bamboo-config/src/config.rs").read_text(encoding="utf-8")
    key = re.search(r'pub const JIANDU_PLUGIN_PUBLIC_KEY: &str =\s*"([0-9a-f]{64})";', source)
    if not key or not re.fullmatch(rb"[0-9a-f]{128}", signature.strip()):
        raise ValueError("missing Jiandu publisher key or malformed signature")
    public = directory / "public.der"
    public.write_bytes(bytes.fromhex("302a300506032b6570032100" + key.group(1)))
    sig = directory / "signature"
    sig.write_bytes(bytes.fromhex(signature.decode("ascii")))
    bundle = directory / "bundle"
    bundle.write_bytes(data)
    subprocess.run(
        [os.environ.get("OPENSSL", "openssl"), "pkeyutl", "-verify", "-rawin",
         "-pubin", "-keyform", "DER", "-inkey", public, "-in", bundle, "-sigfile", sig],
        stdout=subprocess.DEVNULL, check=True, timeout=15,
    )


def tar_entry(data, name):
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        entry = archive.getmember(name)
        if not entry.isfile():
            raise ValueError(f"expected regular file {name}")
        return archive.extractfile(entry).read()


def stage():
    system = platform.system()
    if system not in TARGETS or (system != "Darwin" and platform.machine().lower() not in {"x86_64", "amd64"}):
        raise ValueError("unsupported Jiandu plugin platform")
    os_name, filename = TARGETS[system]
    release = json.loads(RECEIPT.read_text(encoding="utf-8"))["release"]
    version = release["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("invalid Jiandu release version")
    url = f"{BASE}/jiandu-plugin-{version}.tgz"
    destination = ROOT / "target/test-plugins/jiandu/bin" / os_name / filename
    if destination.parent.resolve() != destination.parent:
        raise ValueError("test plugin destination must be inside the checkout")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        directory = Path(tmp)
        package = fetch(url)
        metadata = json.loads(tar_entry(package, "package/package.json"))
        if metadata["name"] != "@bigduu/jiandu-plugin" or metadata["version"] != version:
            raise ValueError("unexpected Jiandu npm package identity")
        bundle = checked(tar_entry(package, "package/bundle.tar.gz"), release["sha256"], "bundle")
        verify_signature(bundle, tar_entry(package, "package/bundle.tar.gz.sig"), directory)
        manifest = json.loads(checked(tar_entry(bundle, "plugin.json"), release["manifest_sha256"], "manifest"))
        if manifest["id"] != "jiandu" or manifest["version"] != version or os_name not in manifest["artifacts"]:
            raise ValueError("unexpected Jiandu plugin identity or platform")
        executable = tar_entry(package, f"package/bin/{os_name}/{filename}")
        staged = directory / filename
        staged.write_bytes(checked(executable, release["executable_sha256"][os_name], "executable"))
        staged.chmod(0o755)
        staged.replace(destination)
    return destination


if __name__ == "__main__":
    path = stage()
    if os.environ.get("GITHUB_ENV"):
        if "\n" in str(path) or "\r" in str(path):
            raise ValueError("invalid test plugin path")
        with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as env:
            print(f"BAMBOO_TEST_JIANDU_PLUGIN={path}", file=env)
    print(path)
