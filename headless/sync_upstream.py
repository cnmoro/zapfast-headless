"""Stage the official ZapFast delta in a disposable checkout. Never push from here."""

import argparse
import os
import re
import runpy
import subprocess
import sys
import tomllib
from pathlib import Path

from protocol import EXPECTED, revision

OFFICIAL = "https://github.com/crmne/zapfast.git"
MARKER = Path("headless/upstream.rev")
MANIFEST = Path("headless/Cargo.toml")
LOCK = Path("headless/Cargo.lock")


def git(*args, data=None):
    return subprocess.run(["git", *args], check=True, input=data, stdout=subprocess.PIPE).stdout


def sha(value):
    if not re.fullmatch("[0-9a-f]{40}", value):
        raise ValueError("Invalid Git object ID")
    return value


def report(message):
    print(message, flush=True)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as summary:
            print(message, file=summary)


def output(**fields):
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a") as file:
            for key, value in fields.items():
                print(f"{key}={value}", file=file)


def remote_head(url=OFFICIAL):
    return sha(git("ls-remote", "--exit-code", url, "refs/heads/main").decode().split()[0])


def stage(old, target):
    """Apply only the delta since our last import. Preserve fork-only changes."""
    git("merge-base", "--is-ancestor", old, target)
    if git("diff", "--name-only", "--no-renames", old, target, "--", "headless"):
        raise ValueError("Upstream now changes headless/. Resolve the overlap manually.")
    if git("diff", "--name-only", "--no-renames", old, target, "--", ".github/workflows"):
        report("⚠️ O oficial mudou seus workflows. O fork mantém os próprios workflows.")
    patch = git(
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--no-renames",
        "--binary",
        "--full-index",
        old,
        target,
        "--",
        ".",
        ":(exclude).github/workflows",
    )
    if patch:
        git("apply", "--index", "--3way", "--whitespace=nowarn", "-", data=patch)
    if git("diff", "--cached", "--name-only", "--", "headless", ".github/workflows"):
        raise ValueError("Protected fork files changed")
    if Path("Cargo.toml").is_symlink() or not Path("Cargo.toml").is_file():
        raise ValueError("Unexpected upstream manifest")
    changed_pin = revision(Path("Cargo.toml").read_text()) != revision(MANIFEST.read_text())
    if changed_pin:
        subprocess.run([sys.executable, "-I", "headless/protocol.py", "--sync"], check=True)
        git("add", "--", str(MANIFEST))
    MARKER.write_text(target + "\n")
    git("add", "--", str(MARKER))
    return changed_pin


def update_lock(replay_dir):
    if replay_dir is None:
        # Resolve only after a pin change. Run Cargo exclusively in the read-only job.
        subprocess.run(
            ["cargo", "metadata", "--format-version=1", "--manifest-path", str(MANIFEST)],
            stdout=subprocess.DEVNULL,
            check=True,
        )
    else:
        candidate = replay_dir / "Cargo.lock"
        if not candidate.is_file() or candidate.is_symlink() or LOCK.is_symlink():
            raise ValueError("Expected one regular Cargo.lock")
        LOCK.write_bytes(candidate.read_bytes())
    pin = revision(MANIFEST.read_text())
    packages = tomllib.loads(LOCK.read_text())["package"]
    sources = [p.get("source", "") for p in packages if p["name"] == "whatsapp-rust"]
    if sources != [f"git+{EXPECTED}?rev={pin}#{pin}"]:
        raise ValueError("Protocol pin missing from the lockfile")
    git("add", "--", str(LOCK))


def prepare(url=OFFICIAL, *, expected=None, replay_dir=None):
    if git("status", "--porcelain", "--untracked-files=normal"):
        raise ValueError("Use a clean, disposable checkout at the repository root")
    old = sha(MARKER.read_text().strip())
    target = remote_head(url)
    if expected is not None and target != sha(expected):
        raise ValueError("Upstream advanced during validation. Retry from a fresh checkout.")
    report(
        f"ZapFast oficial em [`{target[:12]}`](https://github.com/crmne/zapfast/commit/{target})."
    )
    if old == target:
        output(changed="false")
        report("O fork já acompanha esta revisão.")
        return
    report(
        f"[Alterações desde a última importação](https://github.com/crmne/zapfast/compare/{old}...{target})"
    )
    git("fetch", "--no-tags", "--no-recurse-submodules", url, "refs/heads/main")
    if git("rev-parse", "FETCH_HEAD").decode().strip() != target:
        raise ValueError("Upstream changed during fetch. Retry.")
    # Load our policy before applying anything. The upstream revision cannot
    # allow a new dependency source by changing the check in the same patch.
    check_sources = runpy.run_path(".github/scripts/check-dependency-sources.py")["main"]
    pin_changed = stage(old, target)
    if check_sources():
        raise ValueError("Review the changed dependency sources before resolving Cargo.lock")
    if pin_changed:
        update_lock(replay_dir)
        if check_sources():
            raise ValueError("Unexpected source in the resolved lockfile")
    tree = sha(git("write-tree").decode().strip())
    output(changed="true", target=target, tree=tree, pin_changed=str(pin_changed).lower())
    report(
        f"Árvore preparada `{tree}`. "
        + ("O protocolo mudou." if pin_changed else "O protocolo permaneceu igual.")
    )
    print(git("diff", "--cached", "--stat").decode(errors="replace"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect", help="require this exact upstream commit during replay")
    parser.add_argument(
        "--replay-dir", type=Path, help="use the validated Cargo.lock instead of running Cargo"
    )
    args = parser.parse_args()
    if bool(args.expect) != bool(args.replay_dir):
        parser.error("Use --expect and --replay-dir together")
    try:
        prepare(expected=args.expect, replay_dir=args.replay_dir)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        report(
            "Falha na importação. Confira os arquivos em conflito, a origem do protocolo e os logs."
        )
        sys.exit(str(error))
