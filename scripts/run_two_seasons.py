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
    PipelineConfig,
    run_pipeline,
    write_table_only_csv,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the two-season NBA + playoffs Polymarket trade pipeline."
    )
    parser.add_argument("--output-dir", default="outputs", help="Directory for generated CSV outputs.")
    parser.add_argument(
        "--max-conditions",
        type=int,
        default=None,
        help="Optional cap on number of conditionIds (useful for smoke tests).",
    )
    parser.add_argument("--events-page-limit", type=int, default=100)
    parser.add_argument("--events-max-pages", type=int, default=500)
    parser.add_argument("--trades-page-limit", type=int, default=500)
    parser.add_argument("--trades-max-pages", type=int, default=8)
    parser.add_argument("--max-workers", type=int, default=12)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--timeout-seconds", type=int, default=30)
    parser.add_argument("--base-sleep-seconds", type=float, default=0.25)
    parser.add_argument(
        "--write-table-only",
        action="store_true",
        help="Also create outputs/nba_all_trades_table_only.csv after full dataset write.",
    )
    parser.add_argument(
        "--table-only-chunksize",
        type=int,
        default=250000,
        help="Chunk size for table-only extraction.",
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()

    config = PipelineConfig(
        output_dir=Path(args.output_dir),
        max_conditions=args.max_conditions,
        events_page_limit=args.events_page_limit,
        events_max_pages=args.events_max_pages,
        trades_page_limit=args.trades_page_limit,
        trades_max_pages=args.trades_max_pages,
        max_workers=args.max_workers,
        retries=args.retries,
        timeout_seconds=args.timeout_seconds,
        base_sleep_seconds=args.base_sleep_seconds,
    )

    result = run_pipeline(config)
    print("\nPipeline complete:", result)

    if args.write_table_only:
        source_csv = Path(args.output_dir) / FINAL_DATASET_FILENAME
        table_csv = Path(args.output_dir) / TABLE_ONLY_FILENAME
        written = write_table_only_csv(source_csv, table_csv, chunksize=args.table_only_chunksize)
        print(f"Table-only CSV written: {table_csv} ({written} rows)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
