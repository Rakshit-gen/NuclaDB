#!/usr/bin/env python3
"""Archive or restore a stopped cluster on a host with all data disks mounted."""
import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import tarfile
import tempfile


def digest(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)



def sources(arguments):
    nodes = {}
    for argument in arguments:
        node, separator, path = argument.partition("=")
        if not separator or not re.fullmatch(r"[A-Za-z0-9_-]+", node) or node in nodes:
            raise ValueError(f"invalid or duplicate node mapping: {argument}")
        nodes[node] = Path(path).resolve()
    roots = list(nodes.values())
    if any(root.is_relative_to(other) for i, root in enumerate(roots) for other in roots[:i] + roots[i+1:]):
        raise ValueError("node data directories must be separate and cannot be nested")
    return nodes


def backup(destination, nodes):
    destination = destination.resolve()
    if any(destination.is_relative_to(root) for root in nodes.values()):
        raise ValueError("the checkpoint must be outside the source data directories")
    with contextlib.ExitStack() as locks:
        for root in nodes.values():
            if not (root / ".raft").is_dir():
                raise ValueError(f"{root} has no Raft state")
            lock = locks.enter_context((root / "LOCK").open("rb"))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        destination.mkdir(mode=0o700)
        manifest = {}
        for node, root in nodes.items():
            archive = destination / f"{node}.tar"
            with tarfile.open(archive, "x") as stream:
                for entry in sorted(root.iterdir()):
                    if entry.name != "LOCK":
                        stream.add(entry, arcname=entry.name)
            sync(archive)
            manifest[node] = digest(archive)
        with (destination / "manifest.json").open("x") as output:
            json.dump({"version": 1, "nodes": manifest}, output, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        sync(destination)
        sync(destination.parent)


def restore(checkpoint, nodes):
    manifest = json.loads((checkpoint / "manifest.json").read_text())
    if manifest["version"] != 1 or set(manifest["nodes"]) != set(nodes):
        raise ValueError("restore mappings must match every node in the manifest")
    for node, root in nodes.items():
        if root.exists():
            raise ValueError(f"restore destination already exists: {root}")
        if digest(checkpoint / f"{node}.tar") != manifest["nodes"][node]:
            raise ValueError(f"checksum mismatch for {node}")
    # Stage all archives before exposing any destination. A bad archive
    # or an extraction failure leaves the destination paths available for
    # a retry. Each staging directory is on its destination's filesystem.
    with contextlib.ExitStack() as stages:
        ready = []
        for node, root in nodes.items():
            stage = Path(stages.enter_context(tempfile.TemporaryDirectory(prefix=".nucladb-restore-", dir=root.parent)))
            data = stage / "data"
            data.mkdir(mode=0o700)
            with tarfile.open(checkpoint / f"{node}.tar", "r") as stream:
                stream.extractall(data, filter="data")
            for directory, _, files in os.walk(data, topdown=False):
                for name in files:
                    path = Path(directory) / name
                    if path.is_file() and not path.is_symlink():
                        sync(path)
                sync(directory)
            ready.append((data, root))
        published = []
        try:
            for data, root in ready:
                if root.exists():
                    raise ValueError(f"restore destination already exists: {root}")
                data.rename(root)
                published.append((data, root))
                sync(root.parent)
        except (OSError, ValueError) as error:
            # A rename or parent fsync can fail after an earlier node was
            # published. Move our directories back under staging for cleanup.
            for data, root in reversed(published):
                try:
                    root.rename(data)
                    sync(root.parent)
                except OSError as cleanup_error:
                    error.add_note(f"rollback of {root} failed: {cleanup_error}")
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("backup", "restore"))
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("nodes", nargs="+", metavar="NODE=DATA_DIR")
    args = parser.parse_args()
    operation = backup if args.action == "backup" else restore
    try:
        operation(args.checkpoint, sources(args.nodes))
    except (OSError, ValueError, tarfile.TarError) as error:
        notes = "".join(f"checkpoint: {note}\n" for note in getattr(error, "__notes__", ()))
        parser.exit(1, f"checkpoint: {error}\n{notes}")
