"""Produce and validate the exact Pages tar retained by the feature job."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import zipfile

LIMIT = 1024**3
RECEIPT_LIMIT = 32 * 1024**2
TAR = "artifact.tar"
RECEIPT = "receipt.json"
SOURCE = "_bamboo-ci-source.json"
REDIRECT = b'<meta http-equiv="refresh" content="0;url=bamboo_agent/index.html">\n'


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(stream):
    sha = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        sha.update(block)
    return sha.hexdigest()


def file_hash(path):
    with path.open("rb") as stream:
        return digest(stream)


def configuration():
    """Bind the workspace member selection, lock and exact producer to this checkout."""
    inputs = ("Cargo.toml", "Cargo.lock", ".github/workflows/ci.yml", "scripts/docs_site.py")
    return {name: file_hash(Path(name)) for name in inputs}


def allowed(name):
    return ("\\" not in name and not any(ord(c) < 32 for c in name)
            and all(part and not part.startswith(".") for part in name.split("/")))


def package(site, output, source):
    require(not site.is_symlink() and (site / "bamboo_agent/index.html").is_file(),
            "Missing Rustdoc entry point")
    output.mkdir()
    metadata = json.dumps(source, sort_keys=True).encode()
    for name, data in (("index.html", REDIRECT), (SOURCE, metadata)):
        path = site / name
        require(not path.is_symlink(), "Unexpected site link")
        path.unlink(missing_ok=True)
        path.write_bytes(data)
    files = {}
    archive = output / TAR
    with tarfile.open(archive, "x", format=tarfile.GNU_FORMAT) as tar:
        for path in sorted(site.rglob("*")):
            name = path.relative_to(site).as_posix()
            if any(part.startswith(".") for part in path.relative_to(site).parts):
                continue  # Match the existing Rustdoc upload, which excludes hidden files.
            require(allowed(name) and not path.is_symlink(), "Unexpected site path")
            if path.is_dir():
                continue
            require(path.is_file(), "Unexpected site file type")
            info = tarfile.TarInfo(name)
            info.size = path.stat().st_size
            require(tar.offset + info.size <= LIMIT, "Site exceeds 1 GiB")
            with path.open("rb") as stream:
                files[name] = [info.size, digest(stream)]
                stream.seek(0)
                tar.addfile(info, stream)
    require(archive.stat().st_size <= LIMIT, "Site exceeds 1 GiB")
    receipt = {"source": source, "configuration": configuration(), "files": files,
               "sha256": file_hash(archive)}
    (output / RECEIPT).write_text(json.dumps(receipt, sort_keys=True), encoding="utf-8")
    require((output / RECEIPT).stat().st_size <= RECEIPT_LIMIT, "Oversized site receipt")


def verify(path, source):
    """Stream every regular file. Never extract site paths or repack the tar."""
    require(0 < path.stat().st_size <= LIMIT, "Invalid site size")
    receipt = json.loads((path.parent / RECEIPT).read_bytes())
    require(receipt["configuration"] == configuration(), "Different documentation configuration")
    require(receipt["source"] == source, "Different documentation source")
    require(file_hash(path) == receipt["sha256"], "Changed Pages archive")
    files = receipt["files"]
    required = {"index.html": REDIRECT, SOURCE: json.dumps(source, sort_keys=True).encode()}
    for name, data in required.items():
        require(files[name] == [len(data), hashlib.sha256(data).hexdigest()], "Bad site metadata")
    require("bamboo_agent/index.html" in files, "Missing Rustdoc entry point")
    with tarfile.open(path, "r:") as tar:
        for item in tar:
            require(item.type == tarfile.REGTYPE and not item.pax_headers
                    and not item.linkname and item.mode == 0o644 and allowed(item.name)
                    and item.name in files, "Invalid or duplicate site member")
            size, expected = files.pop(item.name)
            require(item.size == size and 0 <= size <= LIMIT, "Invalid member size")
            with tar.extractfile(item) as stream:
                require(digest(stream) == expected, "Changed site file")
        require(not files, "Incomplete site")
        tar.fileobj.seek(tar.offset)
        padding = tar.fileobj.read(tarfile.RECORDSIZE + 1024)
        require(1024 <= len(padding) <= tarfile.RECORDSIZE + 512
                and not any(padding) and not tar.fileobj.read(1), "Invalid tar trailer")


def unpack(transport, output, source):
    with zipfile.ZipFile(transport) as z:
        require(sorted(z.namelist()) == [TAR, RECEIPT], "Unexpected documentation transport")
        for name, limit in ((RECEIPT, RECEIPT_LIMIT), (TAR, LIMIT)):
            require(0 < z.getinfo(name).file_size <= limit, "Oversized documentation entry")
            with z.open(name) as stream, (output / name).open("xb") as dest:
                shutil.copyfileobj(stream, dest)
    verify(output / TAR, source)


if __name__ == "__main__":
    source = {key: os.environ[key] for key in (
        "GITHUB_REPOSITORY", "GITHUB_SHA", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT",
        "PR_NUMBER", "PR_HEAD_SHA")}
    source["tree"] = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    package(Path("target/doc"), Path("target/pages"), source)
    print("Rustdoc source", source["GITHUB_SHA"])
