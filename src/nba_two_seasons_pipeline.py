from __future__ import annotations

import csv
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import requests

GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
DATA_BASE_URL = "https://data-api.polymarket.com"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

SEASON_WINDOWS: list[dict[str, Any]] = [
    {
        "season_label": "2024-25",
        "start": pd.Timestamp("2024-10-01T00:00:00Z"),
        "end": pd.Timestamp("2025-07-31T23:59:59.999999Z"),
    },
    {
        "season_label": "2025-26",
        "start": pd.Timestamp("2025-10-01T00:00:00Z"),
        "end": pd.Timestamp("2026-07-31T23:59:59.999999Z"),
    },
]

FINAL_DATASET_FILENAME = "nba_all_trades_2024_25_and_2025_26.csv"
SUMMARY_FILENAME = "nba_all_trades_summary.csv"
TABLE_ONLY_FILENAME = "nba_all_trades_table_only.csv"
TMP_UNSORTED_FILENAME = "_tmp_nba_all_trades_unsorted.csv"

NBA_TEAM_KEYWORDS = {
    "hawks",
    "celtics",
    "nets",
    "hornets",
    "bulls",
    "cavaliers",
    "mavericks",
    "nuggets",
    "pistons",
    "warriors",
    "rockets",
    "pacers",
    "clippers",
    "lakers",
    "grizzlies",
    "heat",
    "bucks",
    "timberwolves",
    "pelicans",
    "knicks",
    "thunder",
    "magic",
    "76ers",
    "suns",
    "blazers",
    "kings",
    "spurs",
    "raptors",
    "jazz",
    "wizards",
}

TABLE_ONLY_COLUMNS = [
    "season_label",
    "event_title",
    "team_a",
    "team_b",
    "matchup",
    "conditionId",
    "outcome",
    "price",
    "size",
    "side",
    "timestamp_utc",
]


@dataclass
class PipelineConfig:
    output_dir: Path = Path("outputs")
    max_conditions: int | None = None
    events_page_limit: int = 100
    events_max_pages: int = 500
    trades_page_limit: int = 500
    trades_max_pages: int = 8
    max_workers: int = 12
    retries: int = 3
    timeout_seconds: int = 30
    base_sleep_seconds: float = 0.25


def _snippet(value: Any, max_chars: int = 240) -> str:
    return str(value or "").replace("\n", " ").strip()[:max_chars]


def _extract_list(payload: Any, preferred_key: str | None = None) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        keys: list[str] = []
        if preferred_key:
            keys.append(preferred_key)
        keys.extend(["data", "results", "items", "events", "markets", "tags", "trades"])
        for key in keys:
            value = payload.get(key)
            if isinstance(value, list):
                return [item for item in value if isinstance(item, dict)]
    return []


def request_json(
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 30,
    retries: int = 3,
    base_sleep: float = 0.25,
) -> tuple[Any, requests.Response]:
    last_error: str | None = None
    for attempt in range(retries):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            if response.status_code == 200:
                try:
                    return response.json(), response
                except Exception as exc:  # pragma: no cover - defensive
                    raise RuntimeError(f"Invalid JSON from {response.url}: {_snippet(response.text)}") from exc
            if response.status_code in RETRYABLE_STATUS:
                last_error = f"HTTP {response.status_code}: {_snippet(response.text)}"
                time.sleep(base_sleep * (2**attempt))
                continue
            raise RuntimeError(f"HTTP {response.status_code} from {response.url}: {_snippet(response.text)}")
        except requests.RequestException as exc:
            last_error = str(exc)
            time.sleep(base_sleep * (2**attempt))
    raise RuntimeError(f"Failed GET {url} after retries. Last error: {last_error}")


def parse_tag_ids(tags_value: Any) -> list[int]:
    parsed: list[int] = []

    if isinstance(tags_value, str):
        for piece in tags_value.split(","):
            token = piece.strip()
            if not token:
                continue
            try:
                parsed.append(int(token))
            except ValueError:
                continue
    elif isinstance(tags_value, list):
        for item in tags_value:
            if isinstance(item, int):
                parsed.append(item)
            elif isinstance(item, str):
                token = item.strip()
                if not token:
                    continue
                try:
                    parsed.append(int(token))
                except ValueError:
                    continue
            elif isinstance(item, dict):
                try:
                    parsed.append(int(item.get("id")))
                except (TypeError, ValueError):
                    continue

    return list(dict.fromkeys(parsed))


def get_events_page(
    tag_id: int,
    limit: int,
    offset: int,
    extra_filters: dict[str, Any] | None,
    config: PipelineConfig,
) -> tuple[Any, requests.Response, dict[str, Any]]:
    params: dict[str, Any] = {
        "tag_id": int(tag_id),
        "limit": int(limit),
        "offset": int(offset),
    }
    if extra_filters:
        params.update(extra_filters)

    params_with_archived = dict(params)
    params_with_archived.setdefault("archived", "false")

    try:
        payload, response = request_json(
            f"{GAMMA_BASE_URL}/events",
            params=params_with_archived,
            timeout=config.timeout_seconds,
            retries=config.retries,
            base_sleep=config.base_sleep_seconds,
        )
        return payload, response, params_with_archived
    except RuntimeError as exc:
        if "HTTP 400" not in str(exc):
            raise

    payload, response = request_json(
        f"{GAMMA_BASE_URL}/events",
        params=params,
        timeout=config.timeout_seconds,
        retries=config.retries,
        base_sleep=config.base_sleep_seconds,
    )
    return payload, response, params


def _nba_text_score(events: list[dict[str, Any]]) -> tuple[float, int, int]:
    if not events:
        return 0.0, 0, 0
    hits = 0
    total = 0
    for event in events:
        if not isinstance(event, dict):
            continue
        total += 1
        title = str(event.get("title") or event.get("name") or "").lower()
        slug = str(event.get("slug") or "").lower()
        text = f"{title} {slug}"
        if re.search(r"\\bnba\\b", text):
            hits += 1
            continue
        if any(team in text for team in NBA_TEAM_KEYWORDS):
            hits += 1
    score = (hits / total) if total else 0.0
    return score, hits, total


def probe_tag_candidate(tag_id: int, config: PipelineConfig, limit: int = 20) -> dict[str, Any]:
    probes = [
        ("open", {"active": "true", "closed": "false"}),
        ("closed", {"active": "false", "closed": "true"}),
    ]

    combined_events: list[dict[str, Any]] = []
    first_url: str | None = None
    first_params: dict[str, Any] | None = None
    total_events = 0

    for _, filters in probes:
        payload, response, params_used = get_events_page(
            tag_id=tag_id,
            limit=limit,
            offset=0,
            extra_filters=filters,
            config=config,
        )
        events = _extract_list(payload, preferred_key="events")
        total_events += len(events)
        combined_events.extend(events)
        if first_url is None:
            first_url = response.url
            first_params = params_used

    score, hits, total = _nba_text_score(combined_events)
    return {
        "tag_id": int(tag_id),
        "score": score,
        "nba_hits": hits,
        "events_seen": total,
        "events_count": total_events,
        "probe_url": first_url,
        "probe_params": first_params,
    }


def select_working_tag(candidates: list[int], source_label: str, config: PipelineConfig) -> int | None:
    results: list[dict[str, Any]] = []
    for tag_id in candidates:
        try:
            result = probe_tag_candidate(tag_id, config=config, limit=20)
        except Exception as exc:  # pragma: no cover - network defensive
            print(f"probe source={source_label} tag_id={tag_id} -> ERROR {exc}")
            continue

        results.append(result)
        print(
            f"probe source={source_label} tag_id={tag_id} -> events_count={result['events_count']} "
            f"nba_hits={result['nba_hits']}/{result['events_seen']} "
            f"score={result['score']:.3f} params={result['probe_params']}"
        )

    viable = [result for result in results if result["events_count"] > 0]
    if not viable:
        return None

    viable.sort(key=lambda item: (item["score"], item["nba_hits"], item["events_count"]), reverse=True)
    best = viable[0]
    print(
        f"selected tag_id={best['tag_id']} because it had best NBA text score "
        f"({best['nba_hits']}/{best['events_seen']} = {best['score']:.3f}) "
        f"(probe URL: {best['probe_url']})"
    )
    return int(best["tag_id"])


def find_nba_tag_id(config: PipelineConfig) -> int:
    sports_payload, sports_response = request_json(
        f"{GAMMA_BASE_URL}/sports",
        timeout=config.timeout_seconds,
        retries=config.retries,
        base_sleep=config.base_sleep_seconds,
    )

    if not isinstance(sports_payload, list):
        raise RuntimeError(
            f"/sports HTTP {sports_response.status_code} returned non-list. snippet={_snippet(sports_payload)}"
        )

    exact_matches: list[dict[str, Any]] = []
    contains_matches: list[dict[str, Any]] = []

    for entry in sports_payload:
        if not isinstance(entry, dict):
            continue
        sport = str(entry.get("sport") or "").strip().lower()
        if sport == "nba":
            exact_matches.append(entry)
        elif "nba" in sport:
            contains_matches.append(entry)

    nba_entry: dict[str, Any] | None
    if exact_matches:
        nba_entry = exact_matches[0]
    elif contains_matches:
        nba_entry = contains_matches[0]
        print("WARNING: exact sport='nba' not found; using first sport containing 'nba':", nba_entry.get("sport"))
    else:
        raise RuntimeError(
            f"/sports HTTP {sports_response.status_code} returned no NBA entry where sport contains 'nba'."
        )

    tags_raw = nba_entry.get("tags")
    print("sport entry found:", {"sport": nba_entry.get("sport"), "series": nba_entry.get("series"), "tags_raw": tags_raw})
    candidates = parse_tag_ids(tags_raw)
    print("candidate tag_ids (/sports tags):", candidates)

    selected = select_working_tag(candidates, source_label="/sports.tags", config=config)
    if selected is not None:
        return selected

    print("No /sports tag candidate worked. Falling back to /tags search for 'nba'.")
    tags_payload, tags_response = request_json(
        f"{GAMMA_BASE_URL}/tags",
        timeout=config.timeout_seconds,
        retries=config.retries,
        base_sleep=config.base_sleep_seconds,
    )
    tags = _extract_list(tags_payload, preferred_key="tags")
    fallback: list[int] = []

    for tag in tags:
        label = str(tag.get("label") or "").lower()
        slug = str(tag.get("slug") or "").lower()
        if "nba" not in label and "nba" not in slug:
            continue
        try:
            fallback.append(int(tag.get("id")))
        except (TypeError, ValueError):
            continue

    fallback = list(dict.fromkeys(fallback))
    print("fallback /tags source status:", tags_response.status_code)
    print("fallback candidate tag_ids (/tags search):", fallback)

    selected = select_working_tag(fallback, source_label="/tags search", config=config)
    if selected is not None:
        return selected

    raise RuntimeError(f"Could not find working NBA tag_id. sports={candidates} tags={fallback}")


def parse_datetime_any(value: Any) -> pd.Timestamp:
    if value in (None, ""):
        return pd.NaT

    if isinstance(value, (int, float)):
        for unit in ("s", "ms"):
            parsed = pd.to_datetime(value, unit=unit, utc=True, errors="coerce")
            if pd.notna(parsed):
                return parsed

    return pd.to_datetime(value, utc=True, errors="coerce")


def parse_event_start(event: dict[str, Any]) -> pd.Timestamp:
    for key in [
        "startDate",
        "startTime",
        "start_date",
        "start_time",
        "gameStartTime",
        "game_start_time",
        "start",
        "endDate",
    ]:
        parsed = parse_datetime_any(event.get(key))
        if pd.notna(parsed):
            return parsed

    slug = str(event.get("slug") or event.get("eventSlug") or "")
    match = re.search(r"(20\d{2}-\d{2}-\d{2})", slug)
    if match:
        parsed = pd.to_datetime(match.group(1), utc=True, errors="coerce")
        if pd.notna(parsed):
            return parsed

    return pd.NaT


def season_for_ts(timestamp: pd.Timestamp) -> str | None:
    if pd.isna(timestamp):
        return None
    for season in SEASON_WINDOWS:
        if season["start"] <= timestamp <= season["end"]:
            return str(season["season_label"])
    return None


def fetch_events_for_combo(
    tag_id: int,
    filters: dict[str, Any],
    label: str,
    config: PipelineConfig,
) -> list[dict[str, Any]]:
    offset = 0
    events: list[dict[str, Any]] = []

    for page in range(config.events_max_pages):
        payload, response, params_used = get_events_page(
            tag_id=tag_id,
            limit=config.events_page_limit,
            offset=offset,
            extra_filters=filters,
            config=config,
        )
        batch = _extract_list(payload, preferred_key="events")

        if page == 0:
            print(f"events first-page URL [{label}]:", response.url)
            print(f"events first-page params [{label}]:", params_used)

        if not batch:
            break

        events.extend(batch)
        if (page + 1) % 10 == 0:
            print(f"events progress [{label}] page={page + 1} total={len(events)}")

        if len(batch) < config.events_page_limit:
            break

        offset += config.events_page_limit

    print(f"events fetched [{label}]: {len(events)}")
    return events


def clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip(" -:\t\n\r")
    return text or None


def normalize_label_for_match(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return ""
    text = text.lower()
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def looks_like_nba_team(team_name: Any) -> bool:
    if not team_name:
        return False
    text = str(team_name).lower()
    return any(keyword in text for keyword in NBA_TEAM_KEYWORDS)


def is_regular_or_playoffs_event(event_title: Any, event_slug: Any) -> bool:
    text = f"{event_title or ''} {event_slug or ''}".lower()
    excluded = ["preseason", "all-star", "all star", "summer league"]
    return not any(keyword in text for keyword in excluded)


def parse_matchup(event_title: Any, market_question: Any = None) -> tuple[str | None, str | None]:
    candidates = [event_title, market_question]
    patterns = [
        re.compile(r"^(?P<a>.+?)\s+vs\.?\s+(?P<b>.+)$", flags=re.IGNORECASE),
        re.compile(r"^(?P<a>.+?)\s+v\.?\s+(?P<b>.+)$", flags=re.IGNORECASE),
        re.compile(r"^(?P<a>.+?)\s+@\s+(?P<b>.+)$", flags=re.IGNORECASE),
        re.compile(r"^(?P<a>.+?)\s+at\s+(?P<b>.+)$", flags=re.IGNORECASE),
        re.compile(r"^(?P<a>.+?)\s*[\-\u2013\u2014]\s*(?P<b>.+)$", flags=re.IGNORECASE),
    ]

    for source in candidates:
        text = clean_text(source)
        if not text:
            continue
        if ":" in text:
            text = text.split(":", 1)[0].strip()
        for pattern in patterns:
            match = pattern.match(text)
            if not match:
                continue
            team_a = clean_text(match.group("a"))
            team_b = clean_text(match.group("b"))
            if team_a and team_b and team_a.lower() != team_b.lower():
                return team_a, team_b

    return None, None


def extract_trade_page(payload: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    meta: dict[str, Any] = {"next_cursor": None, "next_offset": None, "has_more": None}

    if isinstance(payload, list):
        rows = [item for item in payload if isinstance(item, dict)]
        return rows, meta

    if not isinstance(payload, dict):
        return rows, meta

    for key in ("trades", "data", "results", "items"):
        value = payload.get(key)
        if isinstance(value, list):
            rows = [item for item in value if isinstance(item, dict)]
            break

    if not rows and any(key in payload for key in ("price", "timestamp", "createdAt", "id", "tradeId")):
        rows = [payload]

    meta["next_cursor"] = payload.get("next_cursor") or payload.get("nextCursor")
    meta["next_offset"] = payload.get("next_offset") or payload.get("nextOffset")

    has_more = payload.get("has_more") if "has_more" in payload else payload.get("hasMore")
    if isinstance(has_more, str):
        has_more = has_more.strip().lower() in ("true", "1", "yes")
    if isinstance(has_more, bool):
        meta["has_more"] = has_more

    return rows, meta


def page_signature(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "empty"
    first = rows[0]
    last = rows[-1]
    first_key = first.get("id") or first.get("tradeId") or first.get("timestamp") or first.get("createdAt")
    last_key = last.get("id") or last.get("tradeId") or last.get("timestamp") or last.get("createdAt")
    return f"{len(rows)}|{first_key}|{last_key}"


def iter_trade_pages(
    condition_id: str,
    config: PipelineConfig,
) -> list[tuple[list[dict[str, Any]], str, str, int]]:
    strategies = [("market", condition_id), ("conditionId", condition_id), ("condition_id", condition_id)]

    for strategy_index, (param_name, param_value) in enumerate(strategies, start=1):
        cursor: str | None = None
        offset = 0
        seen_cursors: set[str] = set()
        seen_signatures: set[str] = set()
        any_rows = 0

        for page in range(1, config.trades_max_pages + 1):
            params: dict[str, Any] = {param_name: param_value, "limit": int(config.trades_page_limit)}
            if cursor is not None:
                params["cursor"] = cursor
            else:
                params["offset"] = offset

            try:
                payload, response = request_json(
                    f"{DATA_BASE_URL}/trades",
                    params=params,
                    timeout=config.timeout_seconds,
                    retries=config.retries,
                    base_sleep=config.base_sleep_seconds,
                )
            except RuntimeError as exc:
                print(
                    f"WARNING: trades request failed condition={condition_id} page={page} "
                    f"strategy={param_name}: {exc}"
                )
                break

            rows, meta = extract_trade_page(payload)
            if not rows:
                break

            signature = page_signature(rows)
            if signature in seen_signatures:
                print(
                    "WARNING: repeated trades page signature; "
                    f"stopping condition={condition_id} strategy={param_name}"
                )
                break
            seen_signatures.add(signature)

            any_rows += len(rows)
            yield rows, response.url, param_name, page

            next_cursor = meta.get("next_cursor")
            if next_cursor:
                next_cursor = str(next_cursor)
                if next_cursor in seen_cursors:
                    print(f"WARNING: repeated next_cursor; stopping condition={condition_id}")
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
                continue

            next_offset = meta.get("next_offset")
            if next_offset is not None:
                try:
                    next_offset_int = int(next_offset)
                except (TypeError, ValueError):
                    next_offset_int = None
                if next_offset_int is not None and next_offset_int != offset:
                    offset = next_offset_int
                    cursor = None
                    continue

            if meta.get("has_more") is True or len(rows) == int(config.trades_page_limit):
                offset += int(config.trades_page_limit)
                cursor = None
                continue

            break

        if any_rows > 0:
            if strategy_index > 1:
                print(f"INFO: used fallback trade param {param_name} for {condition_id}")
            return


def to_iso_utc_from_row(row: dict[str, Any]) -> str | None:
    timestamp_raw = row.get("timestamp")
    timestamp = pd.NaT

    if timestamp_raw not in (None, ""):
        try:
            timestamp = pd.to_datetime(float(timestamp_raw), unit="s", utc=True, errors="coerce")
        except (TypeError, ValueError):
            timestamp = pd.NaT

    if pd.isna(timestamp):
        for key in ("createdAt", "created_at", "time"):
            if key not in row:
                continue
            value = row.get(key)
            if value in (None, ""):
                continue
            timestamp = pd.to_datetime(value, utc=True, errors="coerce")
            if pd.notna(timestamp):
                break

    if pd.isna(timestamp):
        return None

    return timestamp.isoformat()


def _output_paths(output_dir: Path) -> dict[str, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    return {
        "tmp_csv": output_dir / TMP_UNSORTED_FILENAME,
        "final_csv": output_dir / FINAL_DATASET_FILENAME,
        "summary_csv": output_dir / SUMMARY_FILENAME,
        "table_only_csv": output_dir / TABLE_ONLY_FILENAME,
    }


def run_pipeline(config: PipelineConfig) -> dict[str, Any]:
    paths = _output_paths(config.output_dir)

    nba_tag_id = find_nba_tag_id(config)
    print("NBA_TAG_ID:", nba_tag_id)

    event_combos = [
        ("active_open", {"active": "true", "closed": "false"}),
        ("closed_only", {"active": "false", "closed": "true"}),
    ]

    all_events_raw: list[dict[str, Any]] = []
    for label, filters in event_combos:
        try:
            all_events_raw.extend(fetch_events_for_combo(nba_tag_id, filters=filters, label=label, config=config))
        except Exception as exc:
            print(f"WARNING: event combo failed [{label}]: {exc}")

    event_by_key: dict[str, dict[str, Any]] = {}
    for event in all_events_raw:
        event_id = event.get("id") or event.get("eventId") or event.get("slug") or event.get("eventSlug")
        if event_id is None:
            continue

        key = str(event_id)
        previous = event_by_key.get(key)
        if previous is None:
            event_by_key[key] = event
            continue

        previous_markets = previous.get("markets") if isinstance(previous.get("markets"), list) else []
        current_markets = event.get("markets") if isinstance(event.get("markets"), list) else []
        if len(current_markets) > len(previous_markets):
            event_by_key[key] = event

    events = list(event_by_key.values())
    print("total unique events pulled (all combos):", len(events))

    condition_meta: dict[str, dict[str, Any]] = {}
    events_per_season: dict[str, set[str]] = {str(season["season_label"]): set() for season in SEASON_WINDOWS}

    missing_event_start = 0
    outside_window_events = 0
    non_matchup_events_skipped = 0
    non_nba_matchups_skipped = 0
    non_primary_markets_skipped = 0
    non_regular_or_playoff_skipped = 0

    for event in events:
        event_start = parse_event_start(event)
        season_label = season_for_ts(event_start)

        event_id = str(event.get("id") or event.get("eventId") or event.get("slug") or "")
        event_title = event.get("title") or event.get("name") or event.get("slug") or "NBA event"
        event_slug = event.get("slug") or event.get("eventSlug")
        event_team_a, event_team_b = parse_matchup(event_title, None)

        if pd.isna(event_start):
            missing_event_start += 1
        elif season_label is None:
            outside_window_events += 1
            continue
        else:
            events_per_season[season_label].add(event_id)

        if not (event_team_a and event_team_b):
            non_matchup_events_skipped += 1
            continue
        if not (looks_like_nba_team(event_team_a) and looks_like_nba_team(event_team_b)):
            non_nba_matchups_skipped += 1
            continue
        if not is_regular_or_playoffs_event(event_title, event_slug):
            non_regular_or_playoff_skipped += 1
            continue

        markets = event.get("markets") or []
        if not isinstance(markets, list):
            continue

        for market in markets:
            if not isinstance(market, dict):
                continue
            if market.get("enableOrderBook") is False:
                continue

            condition_id = market.get("conditionId") or market.get("condition_id") or market.get("conditionID")
            if not condition_id:
                continue
            condition_id = str(condition_id)

            market_question = market.get("question") or market.get("title") or market.get("name")
            if normalize_label_for_match(market_question) != normalize_label_for_match(event_title):
                non_primary_markets_skipped += 1
                continue

            team_a, team_b = parse_matchup(event_title, market_question)
            if not (team_a and team_b):
                team_a, team_b = event_team_a, event_team_b

            row = {
                "conditionId": condition_id,
                "event_id": event_id,
                "event_title": event_title,
                "event_start_time_utc": event_start.isoformat() if pd.notna(event_start) else None,
                "season_label": season_label,
                "team_a": team_a,
                "team_b": team_b,
                "slug": market.get("slug") or market.get("marketSlug") or event_slug,
                "eventSlug": event_slug,
                "icon": market.get("icon") or event.get("icon"),
                "market_question": market_question,
                "outcome": market.get("outcome"),
                "outcomeIndex": market.get("outcomeIndex"),
                "title": market_question or event_title,
            }

            previous = condition_meta.get(condition_id)
            if previous is None:
                condition_meta[condition_id] = row
                continue

            previous_score = sum(
                1
                for key in ("event_start_time_utc", "team_a", "team_b", "market_question", "event_title")
                if previous.get(key)
            )
            current_score = sum(
                1
                for key in ("event_start_time_utc", "team_a", "team_b", "market_question", "event_title")
                if row.get(key)
            )
            if current_score > previous_score:
                condition_meta[condition_id] = row

    print("WARNING: events missing start time kept for trade-time season assignment:", missing_event_start)
    print("events outside requested windows (by event start) skipped:", outside_window_events)
    print("non-matchup events skipped:", non_matchup_events_skipped)
    print("non-NBA matchup events skipped:", non_nba_matchups_skipped)
    print("non-regular/playoff events skipped:", non_regular_or_playoff_skipped)
    print("non-primary markets skipped:", non_primary_markets_skipped)
    print("total markets found:", len(condition_meta))

    condition_ids = list(condition_meta.keys())
    if config.max_conditions is not None:
        condition_ids = condition_ids[: int(config.max_conditions)]
        condition_meta = {condition_id: condition_meta[condition_id] for condition_id in condition_ids}
        print(f"MAX_CONDITIONS applied -> using {len(condition_ids)} conditionIds")

    front_cols = [
        "season_label",
        "event_start_time_utc",
        "event_title",
        "team_a",
        "team_b",
        "matchup",
        "conditionId",
        "outcome",
        "price",
        "size",
        "side",
        "timestamp_utc",
    ]

    extra_cols = [
        "proxyWallet",
        "asset",
        "timestamp",
        "title",
        "slug",
        "icon",
        "eventSlug",
        "outcomeIndex",
        "name",
        "pseudonym",
        "bio",
        "profileImage",
        "profileImageOptimized",
        "transactionHash",
        "id",
        "tradeId",
        "trade_id",
        "orderId",
        "maker",
        "taker",
        "makerAddress",
        "takerAddress",
        "txHash",
        "condition_id",
        "event_id",
        "market_question",
        "created_at",
        "source_request_param",
    ]

    fieldnames = front_cols + [column for column in extra_cols if column not in front_cols]

    def build_rows_for_condition(condition_id: str) -> tuple[str, list[dict[str, Any]], dict[str, int], dict[str, pd.Timestamp | None], dict[str, pd.Timestamp | None]]:
        metadata = condition_meta[condition_id]
        rows_out: list[dict[str, Any]] = []
        season_counts = {str(season["season_label"]): 0 for season in SEASON_WINDOWS}
        season_min = {str(season["season_label"]): None for season in SEASON_WINDOWS}
        season_max = {str(season["season_label"]): None for season in SEASON_WINDOWS}

        for rows, _, request_param, _ in iter_trade_pages(condition_id, config=config):
            for trade in rows:
                timestamp_utc = to_iso_utc_from_row(trade)
                trade_ts = pd.to_datetime(timestamp_utc, utc=True, errors="coerce") if timestamp_utc else pd.NaT

                season_label_local = metadata.get("season_label")
                season_by_trade = season_for_ts(trade_ts)
                if season_label_local is None:
                    season_label_local = season_by_trade
                elif season_by_trade is not None and season_by_trade != season_label_local:
                    season_label_local = season_by_trade

                if season_label_local is None:
                    continue
                if pd.notna(trade_ts) and season_for_ts(trade_ts) != season_label_local:
                    continue

                team_a_local = metadata.get("team_a")
                team_b_local = metadata.get("team_b")
                event_title_local = metadata.get("event_title") or trade.get("title") or ""
                matchup = f"{team_a_local} vs {team_b_local}" if team_a_local and team_b_local else event_title_local

                out = {column: None for column in fieldnames}
                out["season_label"] = season_label_local
                out["event_start_time_utc"] = metadata.get("event_start_time_utc")
                out["event_title"] = event_title_local
                out["team_a"] = team_a_local
                out["team_b"] = team_b_local
                out["matchup"] = matchup
                out["conditionId"] = condition_id
                out["outcome"] = trade.get("outcome") or metadata.get("outcome")
                out["price"] = trade.get("price")
                out["size"] = trade.get("size") or trade.get("amount") or trade.get("quantity")
                out["side"] = trade.get("side")
                out["timestamp_utc"] = timestamp_utc

                out["proxyWallet"] = trade.get("proxyWallet")
                out["asset"] = trade.get("asset")
                out["timestamp"] = trade.get("timestamp")
                out["title"] = trade.get("title") or metadata.get("title")
                out["slug"] = trade.get("slug") or metadata.get("slug")
                out["icon"] = trade.get("icon") or metadata.get("icon")
                out["eventSlug"] = trade.get("eventSlug") or metadata.get("eventSlug")
                out["outcomeIndex"] = trade.get("outcomeIndex") if trade.get("outcomeIndex") is not None else metadata.get("outcomeIndex")
                out["name"] = trade.get("name")
                out["pseudonym"] = trade.get("pseudonym")
                out["bio"] = trade.get("bio")
                out["profileImage"] = trade.get("profileImage")
                out["profileImageOptimized"] = trade.get("profileImageOptimized")
                out["transactionHash"] = trade.get("transactionHash") or trade.get("txHash") or trade.get("tx_hash")
                out["id"] = trade.get("id")
                out["tradeId"] = trade.get("tradeId")
                out["trade_id"] = trade.get("trade_id") or trade.get("tradeId") or trade.get("id")
                out["orderId"] = trade.get("orderId")
                out["maker"] = trade.get("maker") or trade.get("makerAddress")
                out["taker"] = trade.get("taker") or trade.get("takerAddress")
                out["makerAddress"] = trade.get("makerAddress")
                out["takerAddress"] = trade.get("takerAddress")
                out["txHash"] = trade.get("txHash") or trade.get("transactionHash")
                out["condition_id"] = condition_id
                out["event_id"] = metadata.get("event_id")
                out["market_question"] = metadata.get("market_question")
                out["created_at"] = trade.get("createdAt") or trade.get("created_at")
                out["source_request_param"] = request_param

                rows_out.append(out)
                season_counts[str(season_label_local)] += 1

                if pd.notna(trade_ts):
                    if season_min[str(season_label_local)] is None or trade_ts < season_min[str(season_label_local)]:
                        season_min[str(season_label_local)] = trade_ts
                    if season_max[str(season_label_local)] is None or trade_ts > season_max[str(season_label_local)]:
                        season_max[str(season_label_local)] = trade_ts

        return condition_id, rows_out, season_counts, season_min, season_max

    tmp_path = paths["tmp_csv"]
    if tmp_path.exists():
        tmp_path.unlink()

    season_row_counts: dict[str, int] = {str(season["season_label"]): 0 for season in SEASON_WINDOWS}
    season_condition_sets: dict[str, set[str]] = {str(season["season_label"]): set() for season in SEASON_WINDOWS}
    season_min_ts: dict[str, pd.Timestamp | None] = {str(season["season_label"]): None for season in SEASON_WINDOWS}
    season_max_ts: dict[str, pd.Timestamp | None] = {str(season["season_label"]): None for season in SEASON_WINDOWS}

    combined_rows = 0
    print("Starting trades pull for conditionIds:", len(condition_ids))

    with tmp_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()

        completed = 0
        with ThreadPoolExecutor(max_workers=config.max_workers) as executor:
            future_map = {executor.submit(build_rows_for_condition, condition_id): condition_id for condition_id in condition_ids}

            for future in as_completed(future_map):
                condition_id = future_map[future]
                try:
                    ret_cid, rows_out, row_counts, row_min, row_max = future.result()
                except Exception as exc:
                    print(f"WARNING: condition worker failed for {condition_id}: {exc}")
                    completed += 1
                    continue

                current_rows = len(rows_out)
                if rows_out:
                    writer.writerows(rows_out)
                    combined_rows += current_rows

                    for label in season_row_counts:
                        season_row_counts[label] += int(row_counts.get(label, 0))
                        if row_counts.get(label, 0) > 0:
                            season_condition_sets[label].add(ret_cid)

                        min_row = row_min.get(label)
                        max_row = row_max.get(label)
                        if min_row is not None and (season_min_ts[label] is None or min_row < season_min_ts[label]):
                            season_min_ts[label] = min_row
                        if max_row is not None and (season_max_ts[label] is None or max_row > season_max_ts[label]):
                            season_max_ts[label] = max_row

                completed += 1
                if completed % 25 == 0 or completed == len(condition_ids):
                    print(
                        f"progress conditionIds {completed}/{len(condition_ids)} | "
                        f"rows for current cid={current_rows} | total rows={combined_rows}"
                    )

    print("Raw streaming finished. Rows written to temp:", combined_rows)

    dataframe = pd.read_csv(tmp_path, low_memory=False)
    if dataframe.empty:
        print("WARNING: No rows produced after filtering seasons/windows.")

    dataframe["event_start_time_utc"] = pd.to_datetime(dataframe.get("event_start_time_utc"), utc=True, errors="coerce")
    dataframe["timestamp_utc"] = pd.to_datetime(dataframe.get("timestamp_utc"), utc=True, errors="coerce")
    dataframe["conditionId"] = dataframe.get("conditionId").astype("string")
    dataframe["outcome"] = dataframe.get("outcome").astype("string")
    dataframe["season_label"] = dataframe.get("season_label").astype("string")

    sort_columns = ["season_label", "event_start_time_utc", "conditionId", "outcome", "timestamp_utc"]
    dataframe = dataframe.sort_values(sort_columns, kind="mergesort", na_position="last")

    dataframe["event_start_time_utc"] = dataframe["event_start_time_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    dataframe["timestamp_utc"] = dataframe["timestamp_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    front_columns = front_cols + [column for column in dataframe.columns.tolist() if column not in front_cols]
    dataframe = dataframe[front_columns]

    final_path = paths["final_csv"]
    dataframe.to_csv(final_path, index=False)

    summary_rows: list[dict[str, Any]] = []
    for season in SEASON_WINDOWS:
        label = str(season["season_label"])
        min_ts = season_min_ts[label]
        max_ts = season_max_ts[label]
        summary_rows.append(
            {
                "season_label": label,
                "events_count": len(events_per_season[label]),
                "unique_conditionIds": len(season_condition_sets[label]),
                "total_trades_rows": int(season_row_counts[label]),
                "earliest_trade_timestamp_utc": min_ts.strftime("%Y-%m-%dT%H:%M:%SZ") if min_ts is not None else None,
                "latest_trade_timestamp_utc": max_ts.strftime("%Y-%m-%dT%H:%M:%SZ") if max_ts is not None else None,
            }
        )

    summary_df = pd.DataFrame(summary_rows)
    summary_path = paths["summary_csv"]
    summary_df.to_csv(summary_path, index=False)

    if tmp_path.exists():
        tmp_path.unlink()

    print("\nFILES CREATED:")
    print(" -", final_path)
    print(" -", summary_path)

    total_rows = int(sum(season_row_counts.values()))
    print("\nROWS WRITTEN:")
    for season in SEASON_WINDOWS:
        label = str(season["season_label"])
        print(f" - {label}: {season_row_counts[label]}")
    print(" - combined:", total_rows)

    print("\nFIRST 5 ROWS (first 12 columns):")
    if dataframe.empty:
        print("<empty>")
    else:
        print(dataframe[front_cols].head(5).to_string(index=False))

    return {
        "nba_tag_id": nba_tag_id,
        "condition_count": len(condition_ids),
        "total_rows": total_rows,
        "final_csv": str(final_path),
        "summary_csv": str(summary_path),
    }


def write_table_only_csv(
    source_csv: Path,
    output_csv: Path,
    chunksize: int = 250_000,
) -> int:
    rows_written = 0
    first = True
    for chunk in pd.read_csv(source_csv, usecols=TABLE_ONLY_COLUMNS, chunksize=chunksize):
        chunk.to_csv(output_csv, index=False, mode="w" if first else "a", header=first)
        rows_written += len(chunk)
        first = False
    return rows_written
