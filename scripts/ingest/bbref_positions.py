"""
scripts/ingest/bbref_positions.py

Fetches Basketball-Reference's lineup-based position estimates (% of minutes at
PG / SG / SF / PF / C) for one season and resolves each player to an NBA.com
PLAYER_ID.

Source page (one request per run):
    https://www.basketball-reference.com/leagues/NBA_{end_year}_play-by-play.html
    table id "pbp_stats" (regular season) or "pbp_stats_post" (playoffs)

Data courtesy of Sports Reference LLC (basketball-reference.com). Their terms
ask that the source be credited; keep requests well under their limit of
20/minute (robots.txt Crawl-delay: 3).

position_index = 1*PG% + 2*SG% + 3*SF% + 4*PF% + 5*C%   (1.0 = pure PG, 5.0 = pure C)

Output:
    assets/data/raw/{season}/{season_type_slug}/bbref_positions.parquet
        One row per Basketball-Reference table row: per-team rows for traded
        players plus their combined row (is_total=True, team "2TM"/"3TM"/...).
        Columns: Season, SeasonType, bbref_id, bbref_name, bbref_team, is_total,
                 n_team_rows, games, mp, pct_pg, pct_sg, pct_sf, pct_pf, pct_c,
                 position_index, PLAYER_ID, match_method
    reports/bbref_positions.json

Player matching (to raw nba_traditional_totals.parquet for the same season):
    1. normalized name key (same make_key as build_player_aliases.py)
    0. mappings/bbref_overrides.csv (bbref_id -> PLAYER_ID), checked first
    1. normalized name key (same make_key as build_player_aliases.py)
    2. player_aliases.csv: any source_key -> player_key -> NBA name key
    3. name key with Jr./Sr./II/III/IV/V suffix removed on both sides
    Unmatched rows keep PLAYER_ID = NaN and are listed in the report.

Usage:
    .venv/Scripts/python.exe scripts/ingest/bbref_positions.py --season 2024-25 --season-type "Regular Season"
"""

import argparse
import io
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from typing import Callable, TypeVar

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import requests
from bs4 import BeautifulSoup

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.build_player_aliases import make_key  # noqa: E402

BBREF_URL = "https://www.basketball-reference.com/leagues/NBA_{end_year}_play-by-play.html"
USER_AGENT = "Mozilla/5.0 (compatible; personal NBA stats project)"
ALIASES_PATH = os.path.join(REPO_ROOT, "mappings", "player_aliases.csv")
OVERRIDES_PATH = os.path.join(REPO_ROOT, "mappings", "bbref_overrides.csv")

MIN_ROWS = {"Regular Season": 300, "Playoffs": 150}   # a full regular season has ~550-750 rows, playoffs ~220
MIN_MATCH_RATE = 0.95     # share of player-season (total) rows that must resolve to a PLAYER_ID
PCT_SUM_TOL = 0.03        # PG..C shares should sum to ~1.0

T = TypeVar("T")


class BBRefPositionsError(RuntimeError):
    pass


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def atomic_write_parquet(df: pd.DataFrame, out_path: str) -> None:
    tmp_path = out_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, out_path)


def with_retries(fn: Callable[[], T], label: str, attempts: int = 3) -> T:
    last_err: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:
            last_err = e
            if i == attempts:
                break
            wait = 10 * i
            print(f"[WARN] {label} failed (attempt {i}/{attempts}): {e}")
            print(f"[WARN] Waiting {wait}s then retrying...")
            time.sleep(wait)
    assert last_err is not None
    raise last_err


def fetch_page(season: str) -> str:
    end_year = int(season[:4]) + 1
    url = BBREF_URL.format(end_year=end_year)

    def _call() -> str:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=60)
        if r.status_code == 429:
            raise BBRefPositionsError("HTTP 429 from Basketball-Reference (rate limited). Stop and wait before retrying.")
        r.raise_for_status()
        # The server doesn't always declare a charset, and requests then falls back
        # to ISO-8859-1, which garbles names like "Ömer Aşık". The page is UTF-8.
        r.encoding = "utf-8"
        return r.text

    print(f"[INFO] Fetching {url}")
    return with_retries(_call, f"bbref {season}")


def _num(td, attr_first: bool = True) -> float | None:
    if td is None:
        return None
    raw = td.get("csk") if attr_first and td.get("csk") not in (None, "") else td.get_text(strip=True)
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def parse_table(html: str, table_id: str) -> pd.DataFrame:
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=table_id)
    if table is None:
        raise BBRefPositionsError(f"Table '{table_id}' not found on page.")

    rows = []
    for tr in table.find("tbody").find_all("tr"):
        if "thead" in (tr.get("class") or []):
            continue
        name_td = tr.find("td", attrs={"data-stat": "name_display"})
        if name_td is None:
            continue
        get = lambda stat: tr.find("td", attrs={"data-stat": stat})  # noqa: E731
        team_td = get("team_name_abbr")
        rows.append({
            "bbref_id": name_td.get("data-append-csv"),
            "bbref_name": name_td.get_text(strip=True),
            "bbref_team": team_td.get_text(strip=True) if team_td else None,
            "games": _num(get("games"), attr_first=False),
            "mp": _num(get("mp"), attr_first=False),
            "pct_pg": _num(get("pct_1")),
            "pct_sg": _num(get("pct_2")),
            "pct_sf": _num(get("pct_3")),
            "pct_pf": _num(get("pct_4")),
            "pct_c": _num(get("pct_5")),
        })
    df = pd.DataFrame(rows)
    if df.empty:
        raise BBRefPositionsError(f"Table '{table_id}' has no player rows.")
    return df


def add_index_and_totals(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    pct_cols = ["pct_pg", "pct_sg", "pct_sf", "pct_pf", "pct_c"]
    # csk values are fractions (0.722); fall back if a page ever serves whole percents
    if df[pct_cols].max().max() > 1.5:
        df[pct_cols] = df[pct_cols] / 100.0
    df["position_index"] = (
        1 * df["pct_pg"] + 2 * df["pct_sg"] + 3 * df["pct_sf"] + 4 * df["pct_pf"] + 5 * df["pct_c"]
    ) / df[pct_cols].sum(axis=1)

    df["is_total"] = df["bbref_team"].str.fullmatch(r"\d+TM").fillna(False)
    n_rows = df.groupby("bbref_id")["bbref_team"].transform("size")
    # Single-team players: their only row is also their season total.
    df.loc[n_rows == 1, "is_total"] = True
    df["n_team_rows"] = (n_rows - (n_rows > 1).astype(int)).astype(int)
    return df


_SUFFIX_RE = re.compile(r"\s+(jr|sr|ii|iii|iv|v)\.?$", flags=re.IGNORECASE)


def suffixless_key(name: str) -> str:
    return make_key(_SUFFIX_RE.sub("", str(name).strip()))


def load_overrides() -> dict[str, int]:
    """mappings/bbref_overrides.csv: bbref_id,PLAYER_ID,note — for names that don't match automatically."""
    if not os.path.exists(OVERRIDES_PATH):
        return {}
    o = pd.read_csv(OVERRIDES_PATH, dtype={"bbref_id": str}, comment="#")
    return dict(zip(o["bbref_id"], o["PLAYER_ID"].astype(int)))


def resolve_player_ids(df: pd.DataFrame, trad_path: str) -> pd.DataFrame:
    if not os.path.exists(trad_path):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {trad_path}. Run ingest first.")
    trad = pd.read_parquet(trad_path, columns=["PLAYER_ID", "PLAYER_NAME"])
    trad["_key"] = trad["PLAYER_NAME"].astype(str).map(make_key)
    dup = trad["_key"].duplicated(keep=False)
    if dup.any():
        print(f"[WARN] {int(dup.sum())} NBA.com rows share a name key; those keys are not used for matching")
    key_to_pid = trad[~dup].set_index("_key")["PLAYER_ID"].to_dict()

    # alias lookup: any source_key -> player_key, and player_key -> every key it is known by
    aliases = pd.read_csv(ALIASES_PATH, dtype=str)
    src_to_pk = aliases.drop_duplicates(["source_key", "player_key"]).groupby("source_key")["player_key"].agg(set)
    pk_to_keys = aliases.groupby("player_key")["source_key"].agg(set)

    # suffix-insensitive keys ("Robert Williams III" == "Robert Williams")
    trad["_skey"] = trad["PLAYER_NAME"].astype(str).map(suffixless_key)
    sdup = trad["_skey"].duplicated(keep=False)
    skey_to_pid = trad[~sdup].set_index("_skey")["PLAYER_ID"].to_dict()

    overrides = load_overrides()
    valid_pids = set(trad["PLAYER_ID"])

    pids, methods = [], []
    for bbref_id, name in zip(df["bbref_id"], df["bbref_name"].astype(str)):
        if bbref_id in overrides and overrides[bbref_id] in valid_pids:
            pids.append(overrides[bbref_id]); methods.append("override"); continue
        k = make_key(name)
        if k in key_to_pid:
            pids.append(key_to_pid[k]); methods.append("name"); continue
        found = None
        pks = src_to_pk.get(k, set())
        if len(pks) == 1:
            pk = next(iter(pks))
            cands = {key_to_pid[sk] for sk in pk_to_keys.get(pk, set()) | {pk} if sk in key_to_pid}
            if len(cands) == 1:
                found = next(iter(cands))
        if found is not None:
            pids.append(found); methods.append("alias"); continue
        sk = suffixless_key(name)
        if sk in skey_to_pid:
            pids.append(skey_to_pid[sk]); methods.append("suffix"); continue
        pids.append(None); methods.append("unmatched")

    df = df.copy()
    df["PLAYER_ID"] = pd.array(pids, dtype="Int64")
    df["match_method"] = methods
    return df


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    table_id = "pbp_stats" if season_type == "Regular Season" else "pbp_stats_post"

    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    out_path = os.path.join(raw_dir, "bbref_positions.parquet")
    trad_path = os.path.join(raw_dir, "nba_traditional_totals.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", "bbref_positions.json")

    html = fetch_page(season)
    df = parse_table(html, table_id)
    df = add_index_and_totals(df)
    df = resolve_player_ids(df, trad_path)
    df.insert(0, "Season", season)
    df.insert(1, "SeasonType", season_type)

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    totals = df[df["is_total"]]
    n_rows = int(df.shape[0])
    n_players = int(totals.shape[0])
    pct_sum = df[["pct_pg", "pct_sg", "pct_sf", "pct_pf", "pct_c"]].sum(axis=1)
    bad_sum = int(((pct_sum - 1.0).abs() > PCT_SUM_TOL).sum())
    match_rate = float(totals["PLAYER_ID"].notna().mean()) if n_players else 0.0
    dup_pid = int(totals["PLAYER_ID"].dropna().duplicated().sum())

    min_rows = MIN_ROWS[season_type]
    if n_rows < min_rows:
        problems.append(f"Only {n_rows} rows (< {min_rows}).")
    if bad_sum > 0.05 * n_rows:
        problems.append(f"{bad_sum} rows have PG..C shares not summing to 1 (> 5% of rows).")
    if match_rate < MIN_MATCH_RATE:
        problems.append(f"PLAYER_ID match rate {match_rate:.1%} < {MIN_MATCH_RATE:.0%}.")
    if dup_pid:
        problems.append(f"{dup_pid} PLAYER_IDs matched to more than one player-season row.")

    unmatched = (
        totals[totals["PLAYER_ID"].isna()][["bbref_id", "bbref_name", "bbref_team", "mp"]]
        .sort_values("mp", ascending=False)
    )
    report = {
        "generated_at_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "ok": not problems,
        "source": "basketball-reference.com (Sports Reference LLC)",
        "rows": n_rows,
        "player_seasons": n_players,
        "traded_players": int((totals["n_team_rows"] > 1).sum()),
        "match_rate": round(match_rate, 4),
        "matched_by": {m: int(n) for m, n in totals["match_method"].value_counts().items()},
        "rows_pct_sum_off": bad_sum,
        "unmatched": [
            {"bbref_id": r.bbref_id, "name": r.bbref_name, "team": r.bbref_team, "mp": None if pd.isna(r.mp) else int(r.mp)}
            for r in unmatched.itertuples()
        ],
        "problems": problems,
        "output": out_path.replace("\\", "/"),
    }
    ensure_dir(os.path.dirname(report_path))
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if problems:
        raise BBRefPositionsError(f"{season}: " + " | ".join(problems))

    ensure_dir(raw_dir)
    atomic_write_parquet(df, out_path)
    print(f"[OK]   {season}: {n_rows} rows, {n_players} player-seasons, "
          f"{report['traded_players']} traded, match rate {match_rate:.1%} "
          f"(by method: {report['matched_by']})")
    if len(unmatched):
        top = ", ".join(f"{r.bbref_name} ({int(r.mp) if pd.notna(r.mp) else 0} min)" for r in unmatched.head(5).itertuples())
        print(f"[WARN] Unmatched (top by minutes): {top}")
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
