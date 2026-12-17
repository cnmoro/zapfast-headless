"""Check the upstream protocol pin, or copy it into the isolated headless manifest."""
import argparse
import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EXPECTED = "https://github.com/oxidezap/whatsapp-rust"


def revision(text):
    spec = tomllib.loads(text)["dependencies"]["whatsapp-rust"]
    if spec.get("git") != EXPECTED or not re.fullmatch("[0-9a-f]{40}", spec.get("rev", "")):
        raise SystemExit("Review upstream's new whatsapp-rust source before continuing.")
    return spec["rev"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sync", action="store_true", help="update headless/Cargo.toml only")
    args = parser.parse_args()
    upstream = revision((ROOT.parent / "Cargo.toml").read_text())
    path = ROOT / "Cargo.toml"
    text = path.read_text()
    current = revision(text)
    if upstream != current:
        if not args.sync:
            raise SystemExit("Run python3 headless/protocol.py --sync and rebuild the lockfile.")
        if text.count(current) != 1:
            raise SystemExit("Ambiguous protocol revision in headless/Cargo.toml")
        path.write_text(text.replace(current, upstream))
    print(f"whatsapp-rust {upstream}")


if __name__ == "__main__":
    main()
