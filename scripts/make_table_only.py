#!/usr/bin/env python3
from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Allow running from repo root without installing as a package.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.nba_two_seasons_pipeline import (
    FINAL_DATASET_FILENAME,
    TABLE_ONLY_FILENAME,
    write_table_only_csv,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Create table-only CSV from the full two-season dataset.")
    parser.add_argument("--output-dir", default="outputs", help="Directory containing full dataset CSV.")
    parser.add_argument("--source", default=None, help="Optional explicit full dataset path.")
    parser.add_argument("--dest", default=None, help="Optional explicit destination path.")
    parser.add_argument("--chunksize", type=int, default=250000)
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    source = Path(args.source) if args.source else output_dir / FINAL_DATASET_FILENAME
    dest = Path(args.dest) if args.dest else output_dir / TABLE_ONLY_FILENAME

    written = write_table_only_csv(source, dest, chunksize=args.chunksize)
    print(f"Wrote: {dest} ({written} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
