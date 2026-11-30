#!/usr/bin/env python3
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from checkpoint import backup, digest, restore, sources, sync


class CheckpointTest(unittest.TestCase):
    def test_failed_extraction_leaves_all_restore_destinations_available(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nodes = {node: root / f"original-{node}" for node in ("n0", "n1")}
            for node, path in nodes.items():
                (path / ".raft").mkdir(parents=True)
                (path / ".raft" / "state").write_text(node)
                (path / "LOCK").touch()

            checkpoint = root / "checkpoint"
            backup(checkpoint, nodes)
            destinations = {node: root / f"restored-{node}" for node in nodes}
            archive = checkpoint / "n1.tar"
            original = archive.read_bytes()
            archive.write_bytes(b"not an archive")
            manifest = checkpoint / "manifest.json"
            original_manifest = manifest.read_text()
            broken = json.loads(original_manifest)
            broken["nodes"]["n1"] = digest(archive)
            manifest.write_text(json.dumps(broken))
            with self.assertRaises(tarfile.ReadError):
                restore(checkpoint, destinations)
            self.assertTrue(all(not path.exists() for path in destinations.values()))
            self.assertEqual(list(root.glob(".nucladb-restore-*")), [])

            archive.write_bytes(original)
            manifest.write_text(original_manifest)
            restore(checkpoint, destinations)
            for node, path in destinations.items():
                self.assertEqual((path / ".raft" / "state").read_text(), node)

    def test_failed_parent_sync_rolls_back_published_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nodes = {node: root / f"original-{node}" for node in ("n0", "n1")}
            for node, path in nodes.items():
                (path / ".raft").mkdir(parents=True)
                (path / ".raft" / "state").write_text(node)
                (path / "LOCK").touch()
            checkpoint = root / "checkpoint"
            backup(checkpoint, nodes)
            destinations = {node: root / f"restored-{node}" for node in nodes}

            def fail_after_publish(path):
                if path == root and all(dest.exists() for dest in destinations.values()):
                    raise OSError("injected parent directory sync failure")
                sync(path)

            with patch("checkpoint.sync", side_effect=fail_after_publish):
                with self.assertRaisesRegex(OSError, "injected parent directory sync failure"):
                    restore(checkpoint, destinations)
            self.assertFalse(any(path.exists() for path in destinations.values()))
            self.assertEqual(list(root.glob(".nucladb-restore-*")), [])

            restore(checkpoint, destinations)
            for node, path in destinations.items():
                self.assertEqual((path / ".raft" / "state").read_text(), node)

    def test_rejects_nested_node_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                sources([f"n0={tmp}/data", f"n1={tmp}/data/n1"])


if __name__ == "__main__":
    unittest.main()
