"""Reproduce Phase 4 DuckDB EDA tables and figures without Jupyter."""

import argparse
from pathlib import Path
import sys

import matplotlib

matplotlib.use("Agg")

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))
from nyc_taxi.travel_analysis import run_eda


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPO_ROOT,
                        help="Repository root containing data/analytical and data/reference")
    args = parser.parse_args()
    run_eda(args.root)
    print(f"Phase 4 EDA passed. Outputs: {args.root.resolve() / 'outputs'}")


if __name__ == "__main__":
    main()
