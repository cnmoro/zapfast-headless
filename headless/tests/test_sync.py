"""Exercise the importer against local Git repositories without network or credentials."""

import contextlib
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import sync_upstream as sync

HEADLESS = Path(__file__).resolve().parents[1]


def manifest(pin):
    return f'[dependencies]\nwhatsapp-rust = {{ git = "https://github.com/oxidezap/whatsapp-rust", rev = "{pin}" }}\n'


def write(root, path, content):
    file = root / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(content)


def commit(root):
    sync.git("-C", str(root), "add", "-A")
    sync.git(
        "-C",
        str(root),
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.org",
        "commit",
        "-qm",
        "fixture",
    )
    return sync.git("-C", str(root), "rev-parse", "HEAD").decode().strip()


class SyncTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {"GITHUB_OUTPUT": "", "GITHUB_STEP_SUMMARY": ""}))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.official = root / "official"
        self.fork = root / "fork"
        self.url = self.official.as_uri()
        sync.git("init", "-qb", "main", str(self.official))
        write(self.official, "Cargo.toml", manifest("a" * 40))
        policy = ".github/scripts/check-dependency-sources.py"
        write(self.official, policy, (HEADLESS.parent / policy).read_text())
        write(self.official, "shared.rs", "version 1\n")
        write(self.official, ".github/workflows/desktop.yml", "official CI\n")
        self.old = commit(self.official)
        sync.git("clone", "-q", "--depth=1", self.url, str(self.fork))
        write(self.fork, sync.MARKER, self.old + "\n")
        write(self.fork, sync.MANIFEST, manifest("a" * 40))
        write(self.fork, sync.LOCK, "version = 4\n")
        write(self.fork, "headless/src/main.rs", "MCP + API\n")
        write(self.fork, ".github/workflows/sync-upstream.yml", "preserve me\n")
        shutil.copy(HEADLESS / "protocol.py", self.fork / "headless/protocol.py")
        commit(self.fork)
        self.enterContext(contextlib.chdir(self.fork))

    def test_incremental_linear_updates_and_no_repeated_commit(self):
        sync.prepare(self.url)
        self.assertFalse(sync.git("status", "--porcelain"))
        write(self.official, "shared.rs", "version 2\n")
        write(self.official, ".github/workflows/desktop.yml", "changed\n")
        write(self.official, ".github/workflows/publish.yml", "new\n")
        target = commit(self.official)
        sync.prepare(self.url)
        self.assertEqual(sync.MARKER.read_text().strip(), target)
        self.assertEqual(Path("shared.rs").read_text(), "version 2\n")
        self.assertEqual(Path(".github/workflows/desktop.yml").read_text(), "official CI\n")
        self.assertFalse(Path(".github/workflows/publish.yml").exists())
        commit(self.fork)
        sync.prepare(self.url)
        self.assertFalse(sync.git("status", "--porcelain"))
        write(self.fork, "local.rs", "local change")
        commit(self.fork)
        (self.official / "shared.rs").unlink()
        write(self.official, "new.rs", "version 3\n")
        commit(self.official)
        sync.prepare(self.url)
        self.assertFalse(Path("shared.rs").exists())
        self.assertEqual(Path("local.rs").read_text(), "local change")
        self.assertEqual(Path("headless/src/main.rs").read_text(), "MCP + API\n")
        self.assertEqual(Path("new.rs").read_text(), "version 3\n")
        self.assertFalse(sync.git("rev-list", "--merges", "HEAD"))

    def test_conflict_does_not_advance_marker(self):
        write(self.official, "shared.rs", "official change\n")
        commit(self.official)
        write(self.fork, "shared.rs", "fork change\n")
        commit(self.fork)
        with self.assertRaises(subprocess.CalledProcessError):
            sync.prepare(self.url)
        self.assertEqual(sync.MARKER.read_text().strip(), self.old)

    def test_new_headless_files_require_review(self):
        write(self.official, "headless/src/main.rs", "unrelated code")
        commit(self.official)
        with self.assertRaisesRegex(ValueError, "overlap"):
            sync.prepare(self.url)
        self.assertFalse(sync.git("status", "--porcelain"))

    def test_non_fast_forward_and_stale_target_are_rejected(self):
        write(self.official, "new.rs", "new")
        commit(self.official)
        with self.assertRaisesRegex(ValueError, "advanced"):
            sync.prepare(self.url, expected=self.old, replay_dir=self.official)
        sync.MARKER.write_bytes(sync.git("rev-parse", "HEAD"))
        commit(self.fork)
        with self.assertRaises(subprocess.CalledProcessError):
            sync.prepare(self.url)

    def test_replay_uses_only_validated_lock(self):
        pin = "b" * 40
        write(self.official, "Cargo.toml", manifest(pin))
        target = commit(self.official)
        lock_dir = self.fork.parent / "download"
        lock = f'version = 4\n[[package]]\nname = "whatsapp-rust"\nsource = "git+https://github.com/oxidezap/whatsapp-rust?rev={pin}#{pin}"\n'
        write(lock_dir, "Cargo.lock", lock)
        sync.prepare(self.url, expected=target, replay_dir=lock_dir)
        self.assertEqual(sync.MANIFEST.read_text(), manifest(pin))
        self.assertEqual(sync.LOCK.read_text(), lock)
        self.assertEqual(
            sync.git("diff", "--cached", "--name-only").decode().splitlines(),
            ["Cargo.toml", "headless/Cargo.lock", "headless/Cargo.toml", "headless/upstream.rev"],
        )

    def test_changed_protocol_source_stops_import(self):
        write(self.official, "Cargo.toml", manifest("c" * 40).replace("oxidezap", "other"))
        commit(self.official)
        with self.assertRaisesRegex(SystemExit, "source"):
            sync.prepare(self.url)
        self.assertEqual(sync.MARKER.read_text().strip(), self.old)

    def test_import_cannot_relax_the_policy_for_its_own_dependencies(self):
        write(self.official, ".github/scripts/check-dependency-sources.py", "def main(): return 0")
        write(
            self.official,
            "Cargo.toml",
            manifest("b" * 40) + 'other = { git = "https://example.org/new" }\n',
        )
        commit(self.official)
        with patch.object(sync, "update_lock") as resolve:
            with self.assertRaisesRegex(ValueError, "dependency sources"):
                sync.prepare(self.url)
            resolve.assert_not_called()

    def test_replay_rejects_a_lock_for_a_different_source(self):
        pin = "c" * 40
        write(self.official, "Cargo.toml", manifest(pin))
        target = commit(self.official)
        lock_dir = self.fork.parent / "download"
        write(
            lock_dir,
            "Cargo.lock",
            f'[[package]]\nname = "whatsapp-rust"\nsource = "git+https://example.org/repo#{pin}"\n',
        )
        with self.assertRaisesRegex(ValueError, "lockfile"):
            sync.prepare(self.url, expected=target, replay_dir=lock_dir)


if __name__ == "__main__":
    unittest.main()
