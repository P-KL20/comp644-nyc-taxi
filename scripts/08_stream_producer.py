"""Publish prepared taxi replay files to a local Spark inbox."""

import argparse
import filecmp
from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile
from time import sleep

ROOT = Path(__file__).resolve().parents[1]


def publish(prepared, inbox, delay):
    if prepared == inbox or prepared in inbox.parents or inbox in prepared.parents:
        raise ValueError("Use separate prepared and inbox directories")
    files = sorted(prepared.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No prepared Parquet files in {prepared}")

    inbox.mkdir(parents=True, exist_ok=True)
    for source in files:
        target = inbox / source.name
        if target.exists():
            if not filecmp.cmp(source, target, shallow=False):
                raise FileExistsError(f"Inbox contains a different file: {target}")
            continue

        with NamedTemporaryFile(prefix=".publishing-", dir=inbox, delete=False) as temp:
            pending = Path(temp.name)
            try:
                with source.open("rb") as original:
                    copyfileobj(original, temp)
                temp.close()
                pending.rename(target)
            finally:
                pending.unlink(missing_ok=True)
        print(f"Published {target.name}", flush=True)
        sleep(delay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepared", type=Path, default=ROOT / "data/streaming/prepared")
    parser.add_argument("--run-dir", type=Path, default=ROOT / "data/streaming/demo")
    parser.add_argument("--delay", type=float, default=3)
    args = parser.parse_args()
    if not 0 <= args.delay < float("inf"):
        parser.error("--delay must be finite and nonnegative")
    publish(args.prepared.resolve(), args.run_dir.resolve() / "inbox", args.delay)


if __name__ == "__main__":
    main()
