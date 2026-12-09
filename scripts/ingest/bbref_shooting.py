"""
scripts/ingest/bbref_shooting.py

Fetches Basketball-Reference's shooting by distance for one season (share of field goal attempts and
FG% from 0-3 ft, 3-10 ft, 10-16 ft, 16 ft to the 3-point line, and 3PT) and resolves each player to an
NBA.com PLAYER_ID. build_season.py uses each player's zone totals to estimate where his shots in each
play type came from.

Source page (one request per run):
    https://www.basketball-reference.com/leagues/NBA_{end_year}_shooting.html
    table id "shooting" (regular season) or "shooting_post" (playoffs)

Data courtesy of Sports Reference LLC (basketball-reference.com). Their terms ask that the source be
credited; keep requests well under their limit of 20/minute (robots.txt Crawl-delay: 3).

The page gives shares and percentages, not counts. Staging multiplies the shares by the player's NBA.com
field goal attempts.

Output:
    assets/data/raw/{season}/{season_type_slug}/bbref_shooting.parquet
        One row per Basketball-Reference table row: per-team rows for traded players plus their
        combined row (is_total=True, team "2TM"/"3TM"/...).
        Columns: Season, SeasonType, bbref_id, bbref_name, bbref_team, is_total, games, mp,
                 avg_dist, pct_fga_00_03, pct_fga_03_10, pct_fga_10_16, pct_fga_16_xx, pct_fga_fg3a,
                 fg_pct_00_03, fg_pct_03_10, fg_pct_10_16, fg_pct_16_xx, fg_pct_fg3a,
                 pct_ast_fg2, pct_ast_fg3, PLAYER_ID, match_method
    reports/bbref_shooting.json

Player matching: same rules as bbref_positions.py (overrides, name key, aliases, suffix-free key).

Usage:
    .venv/Scripts/python.exe scripts/ingest/bbref_shooting.py --season 2024-25 --season-type "Regular Season"
"""

import argparse
import json
import os
import sys

import pandas as pd
import requests
from bs4 import BeautifulSoup

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.bbref_positions import (  # noqa: E402  (also sets UTF-8 stdout)
    USER_AGENT, atomic_write_parquet, ensure_dir, resolve_player_ids, utc_now_iso, with_retries,
)

BBREF_URL = "https://www.basketball-reference.com/leagues/NBA_{end_year}_shooting.html"

ZONES = ["00_03", "03_10", "10_16", "16_xx", "fg3a"]
STATS = (["avg_dist"] + [f"pct_fga_{z}" for z in ZONES] + [f"fg_pct_{z}" for z in ZONES]
         + ["pct_ast_fg2", "pct_ast_fg3"])

MIN_ROWS = 300            # a full regular season has ~550-750 rows
MIN_MATCH_RATE = 0.95     # share of player-season (total) rows that must resolve to a PLAYER_ID
SHARE_SUM_TOL = 0.03      # zone shares should sum to ~1.0: each is rounded to 3 decimals, and in
                          # 2021-22 and 2022-23 about 1-2% of shots have no distance (shares sum to ~0.985;
                          # build_season.py rescales them to sum to 1)


class BBRefShootingError(RuntimeError):
    pass


def fetch_page(season: str) -> str:
    end_year = int(season[:4]) + 1
    url = BBREF_URL.format(end_year=end_year)

    def _call() -> str:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=60)
        if r.status_code == 429:
            raise BBRefShootingError("HTTP 429 from Basketball-Reference (rate limited). Stop and wait before retrying.")
        r.raise_for_status()
        r.encoding = "utf-8"
        return r.text

    print(f"[INFO] Fetching {url}")
    return with_retries(_call, f"bbref shooting {season}")


def _float(td) -> float | None:
    if td is None:
        return None
    try:
        return float(td.get_text(strip=True))
    except ValueError:
        return None


def parse_table(html: str, table_id: str) -> pd.DataFrame:
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id=table_id)
    if table is None:
        raise BBRefShootingError(f"Table '{table_id}' not found on page.")

    rows = []
    for tr in table.find("tbody").find_all("tr"):
        if "thead" in (tr.get("class") or []):
            continue
        name_td = tr.find("td", attrs={"data-stat": "name_display"})
        if name_td is None:
            continue
        get = lambda stat: tr.find("td", attrs={"data-stat": stat})  # noqa: E731
        team_td = get("team_name_abbr")
        row = {
            "bbref_id": name_td.get("data-append-csv"),
            "bbref_name": name_td.get_text(strip=True),
            "bbref_team": team_td.get_text(strip=True) if team_td else None,
            "games": _float(get("games")),
            "mp": _float(get("mp")),
        }
        row.update({s: _float(get(s)) for s in STATS})
        rows.append(row)
    df = pd.DataFrame(rows)
    if df.empty:
        raise BBRefShootingError(f"Table '{table_id}' has no player rows.")
    return df


def mark_totals(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["is_total"] = df["bbref_team"].str.fullmatch(r"\d+TM").fillna(False)
    n_rows = df.groupby("bbref_id")["bbref_team"].transform("size")
    df.loc[n_rows == 1, "is_total"] = True     # single-team players: their only row is the season total
    return df


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    table_id = "shooting" if season_type == "Regular Season" else "shooting_post"

    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    out_path = os.path.join(raw_dir, "bbref_shooting.parquet")
    trad_path = os.path.join(raw_dir, "nba_traditional_totals.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", "bbref_shooting.json")

    html = fetch_page(season)
    df = parse_table(html, table_id)
    df = mark_totals(df)
    df = resolve_player_ids(df, trad_path)
    df.insert(0, "Season", season)
    df.insert(1, "SeasonType", season_type)

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    totals = df[df["is_total"]]
    n_rows = int(df.shape[0])
    n_players = int(totals.shape[0])
    shot = df[df[[f"pct_fga_{z}" for z in ZONES]].notna().all(axis=1)]
    share_sum = shot[[f"pct_fga_{z}" for z in ZONES]].sum(axis=1)
    bad_sum = int(((share_sum - 1.0).abs() > SHARE_SUM_TOL).sum())
    match_rate = float(totals["PLAYER_ID"].notna().mean()) if n_players else 0.0
    dup_pid = int(totals["PLAYER_ID"].dropna().duplicated().sum())

    if n_rows < MIN_ROWS:
        problems.append(f"Only {n_rows} rows (< {MIN_ROWS}).")
    if bad_sum > 0.05 * max(len(shot), 1):
        problems.append(f"{bad_sum} rows have zone shares not summing to 1 (> 5% of rows with shots).")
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
        "match_rate": round(match_rate, 4),
        "matched_by": {m: int(n) for m, n in totals["match_method"].value_counts().items()},
        "rows_share_sum_off": bad_sum,
        "unmatched": [
            {"bbref_id": r.bbref_id, "name": r.bbref_name, "team": r.bbref_team,
             "mp": None if pd.isna(r.mp) else int(r.mp)}
            for r in unmatched.itertuples()
        ],
        "problems": problems,
        "output": out_path.replace("\\", "/"),
    }
    ensure_dir(os.path.dirname(report_path))
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if problems:
        raise BBRefShootingError(f"{season}: " + " | ".join(problems))

    ensure_dir(raw_dir)
    atomic_write_parquet(df, out_path)
    print(f"[OK]   {season}: {n_rows} rows, {n_players} player-seasons, match rate {match_rate:.1%} "
          f"(by method: {report['matched_by']})")
    if len(unmatched):
        top = ", ".join(f"{r.bbref_name} ({int(r.mp) if pd.notna(r.mp) else 0} min)" for r in unmatched.head(5).itertuples())
        print(f"[WARN] Unmatched (top by minutes): {top}")
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
