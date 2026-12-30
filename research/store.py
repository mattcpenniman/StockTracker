"""Private single-writer content-addressed storage; no network dependencies."""

import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path


def encode(value):
    return json.dumps(
        value, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def utc(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("timezone required")
    return stamp.astimezone(timezone.utc).isoformat()


def symbol(value):
    if not re.fullmatch("[A-Z][A-Z0-9.-]{0,14}", value):
        raise ValueError("invalid symbol")
    return value


def atomic(path, data):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


def require_private(root):
    if root.is_symlink() or not root.is_dir() or root.stat().st_mode & 0o077:
        raise ValueError("private directories required")


def verify(root, version):
    if not re.fullmatch("[a-f0-9]{64}", version):
        raise ValueError("invalid version")
    folder = root / version
    if folder.is_symlink() or any(
        p.is_symlink() or not p.is_file() for p in folder.iterdir()
    ):
        raise ValueError("expected regular files")
    manifest = (folder / "manifest.json").read_bytes()
    if sha(manifest) != version:
        raise ValueError("manifest mismatch")
    result = json.loads(manifest)
    expected = {"manifest.json"}
    for ticker, digest in result["files"].items():
        path = folder / (symbol(ticker) + ".json")
        side = path.with_suffix(".json.sha256")
        if (
            path.is_symlink()
            or side.is_symlink()
            or sha(path.read_bytes()) != digest
            or side.read_text() != digest + "\n"
        ):
            raise ValueError("checksum mismatch")
        expected.update((path.name, side.name))
    if expected != {p.name for p in folder.iterdir()}:
        raise ValueError("unexpected files")
    return result


def activate(root, version):
    verify(root, version)
    atomic(root / "CURRENT", (version + "\n").encode())


def publish(root, records, metadata):
    with tempfile.TemporaryDirectory(dir=root) as work:
        version = _stage(root, Path(work) / "generation", records, metadata)
    activate(root, version)
    return version


def _stage(root, staging, records, metadata):
    files = {}
    for record in records:
        ticker = symbol(record["symbol"])
        data = encode(record)
        if len(data) > 16 * 1024**2 or ticker in files or len(files) >= 600:
            raise ValueError("oversized or duplicate")
        files[ticker] = sha(data)
        atomic(staging / (ticker + ".json"), data)
        atomic(staging / (ticker + ".json.sha256"), (files[ticker] + "\n").encode())
    if not files:
        raise ValueError("empty export")
    manifest = encode(dict(metadata, files=files))
    version = sha(manifest)
    atomic(staging / "manifest.json", manifest)
    if not (root / version).exists():
        staging.rename(root / version)
    return version


def replicate(source, destination, version):
    """One local pin, no network, no pruning. Single writer on trusted filesystems."""
    for root in (source, destination):
        require_private(root)
    if (
        source.samefile(destination)
        or source.resolve() in destination.resolve().parents
        or destination.resolve() in source.resolve().parents
    ):
        raise ValueError("distinct roots required")
    verify(source, version)
    if not (destination / version).exists():
        with tempfile.TemporaryDirectory(dir=destination) as work:
            temp = Path(work)
            folder = temp / version
            for path in (source / version).iterdir():
                atomic(folder / path.name, path.read_bytes())
            verify(temp, version)
            folder.rename(destination / version)
    activate(destination, version)
    return version
