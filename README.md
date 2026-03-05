# polymarket-nba-trade-pipeline

Two-season NBA (+playoffs) Polymarket trade pipeline used to produce:
- `outputs/nba_all_trades_2024_25_and_2025_26.csv`
- `outputs/nba_all_trades_summary.csv`
- optional: `outputs/nba_all_trades_table_only.csv`

The pipeline performs:
- NBA tag/event discovery from Gamma API
- conditionId extraction for primary game markets
- `/trades` pagination from Data API
- normalization + matchup/team parsing
- final CSV sorting/writing and season summary generation

## Outputs

Main full dataset (`outputs/nba_all_trades_2024_25_and_2025_26.csv`) includes front columns:
- `season_label`, `event_start_time_utc`, `event_title`, `team_a`, `team_b`, `matchup`
- `conditionId`, `outcome`, `price`, `size`, `side`, `timestamp_utc`
- plus raw trade/enrichment fields (wallet/trade IDs/slug metadata)

Summary (`outputs/nba_all_trades_summary.csv`) columns:
- `season_label`, `events_count`, `unique_conditionIds`, `total_trades_rows`
- `earliest_trade_timestamp_utc`, `latest_trade_timestamp_utc`

Table-only (`outputs/nba_all_trades_table_only.csv`) columns:
- `season_label`, `event_title`, `team_a`, `team_b`, `matchup`
- `conditionId`, `outcome`, `price`, `size`, `side`, `timestamp_utc`

## Config Used

Season windows (UTC):
- `2024-25`: `2024-10-01` -> `2025-07-31`
- `2025-26`: `2025-10-01` -> `2026-07-31`

Other key config:
- `OUTPUT_DIR`: `outputs`
- `MAX_CONDITIONS`: optional cap for test runs (set `2` for smoke test, `None` for full)
- excludes preseason/all-star/summer-league events
- keeps primary game markets (`market question == event title`)

## Setup

### macOS (venv)

```bash
cd /Users/caleb/Projects/polymarket-nba-trade-pipeline
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Windows (Anaconda + pip)

```bash
cd C:\Users\<you>\Projects\polymarket-nba-trade-pipeline
conda create -n nba-pm python=3.11 -y
conda activate nba-pm
pip install -r requirements.txt
```

## Jupyter Usage (Recommended)

Notebook:
- `notebooks/nba_two_seasons_pull.ipynb`

Run cells in order:
1. Imports/config (`MAX_CONDITIONS=2` for smoke test, `None` for full)
2. Main pull
3. Optional table-only extraction

If needed, install Jupyter separately:
```bash
pip install notebook
jupyter notebook
```

## Script Usage (Headless)

Run full pipeline:
```bash
python scripts/run_two_seasons.py --output-dir outputs
```

Smoke test:
```bash
python scripts/run_two_seasons.py --output-dir outputs --max-conditions 2
```

Run full + table-only in one command:
```bash
python scripts/run_two_seasons.py --output-dir outputs --write-table-only
```

Generate table-only from an existing full CSV:
```bash
python scripts/make_table_only.py --output-dir outputs
```

## Compression

```bash
cd outputs
gzip -9 -k nba_all_trades_2024_25_and_2025_26.csv
gzip -9 -k nba_all_trades_summary.csv
gzip -9 -k nba_all_trades_table_only.csv
```

## Notes

- Outputs can be very large (GB-scale).
- Do not open full CSVs in Excel.
- Prefer pandas or DuckDB for analysis.
- This repo intentionally excludes generated datasets from git.
