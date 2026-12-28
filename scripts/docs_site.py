"""Produce and validate the exact Pages tar retained by the feature job."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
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


def pages_members(files):
    """Match tar -C site -cf artifact.tar . while keeping receipt paths relative."""
    directories = set()
    for name in sorted(files):
        require(allowed(name), "Unexpected site path")
        for parent in reversed(PurePosixPath(name).parents):
            directory = parent.as_posix()
            if directory in directories:
                continue
            require(directory not in files, "Site file used as a directory")
            directories.add(directory)
            info = tarfile.TarInfo("." if directory == "." else f"./{directory}")
            info.type = tarfile.DIRTYPE
            info.mode = 0o755
            yield directory, info
        yield name, tarfile.TarInfo(f"./{name}")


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
    names = set()
    for path in site.rglob("*"):
        relative = path.relative_to(site)
        if any(part.startswith(".") for part in relative.parts):
            continue  # Match the existing Rustdoc upload, which excludes hidden files.
        require(not path.is_symlink(), "Unexpected site link")
        if not path.is_dir():
            require(path.is_file(), "Unexpected site file type")
            names.add(relative.as_posix())
    files = {}
    archive = output / TAR
    with tarfile.open(archive, "x", format=tarfile.GNU_FORMAT) as tar:
        for name, info in pages_members(names):
            path = site / name
            stat = path.stat()
            info.mtime = int(stat.st_mtime)
            if info.isdir():
                tar.addfile(info)
                continue
            info.size = stat.st_size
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
        for name, info in pages_members(files):
            item = tar.next()
            require(item is not None, f"Missing Pages member {info.name}")
            # Older tarfile versions preserve the slash on GNU long directory names.
            actual = item.name.removesuffix("/") if item.isdir() else item.name
            require(actual == info.name and item.type == info.type
                    and item.mode == info.mode and not item.pax_headers and not item.linkname,
                    f"Invalid Pages member {item.name!r}, expected {info.name!r}")
            if info.isdir():
                require(item.size == 0, "Nonempty directory header")
                continue
            size, expected = files[name]
            require(item.size == size and 0 <= size <= LIMIT, "Invalid member size")
            with tar.extractfile(item) as stream:
                require(digest(stream) == expected, "Changed site file")
        require(tar.next() is None, "Extra Pages member")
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
    verify(Path("target/pages") / TAR, source)
    print("Rustdoc source", source["GITHUB_SHA"])
