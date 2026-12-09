"""
scripts/ingest/nba_shot_chart.py

Fetches NBA.com's shot chart for a season: every field-goal attempt with its exact spot on the floor.
Used for shot distances in seasons whose play-by-play rounds distance to the nearest foot (before 2019-20,
and the 2019-20 games only the older play-by-play has), so a shot near a zone line lands on the right side
(docs/filling_every_cell_plan.md, 3a). From 2019-20 on the live play-by-play has distance to a tenth of a
foot and this isn't needed.

Source: stats.nba.com shotchartdetail, one request per team (30 per season). Each team's shots are cached
under assets/data/raw/{season}/{season_type_slug}/shot_chart_teams/{team_id}.parquet, so a rerun only
fetches teams it doesn't have.

Output:
    assets/data/raw/{season}/{season_type_slug}/nba_shot_chart.parquet
        One row per shot. Columns: game_id, event_num (joins nba_pbp_shots on game_id, event_num),
        shooter_id, team_id, made, three, loc_x, loc_y (tenths of a foot from the basket),
        distance (feet, to a tenth)
    reports/nba_shot_chart_{season}_{season_type_slug}.json

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_shot_chart.py --season 2016-17 --season-type "Regular Season"
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from nba_api.stats.endpoints import shotchartdetail
from nba_api.stats.static import teams as static_teams

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_pbp_shots import with_retries  # noqa: E402

SLEEP = 1.5                     # seconds between requests
NOT_NEEDED_FROM = "2020-21"     # every game from here on is on the live play-by-play (tenths of a foot)
MIN_SHOTS_PER_TEAM = 3000       # a full season is ~7,000; fewer means a cut-short response
COLS = ["game_id", "event_num", "shooter_id", "team_id", "made", "three", "loc_x", "loc_y", "distance"]


class ShotChartError(RuntimeError):
    pass


def fetch_team(team_id: int, season: str, season_type: str) -> pd.DataFrame:
    def _call() -> pd.DataFrame:
        return shotchartdetail.ShotChartDetail(
            team_id=team_id, player_id=0, season_nullable=season, season_type_all_star=season_type,
            context_measure_simple="FGA", timeout=60).get_data_frames()[0]
    d = with_retries(_call, f"shot chart {team_id} {season}")
    out = pd.DataFrame({
        "game_id": d["GAME_ID"].astype(str), "event_num": d["GAME_EVENT_ID"].astype("int64"),
        "shooter_id": d["PLAYER_ID"].astype("int64"), "team_id": d["TEAM_ID"].astype("int64"),
        "made": d["SHOT_MADE_FLAG"].astype("int64"), "three": d["SHOT_TYPE"].str.startswith("3"),
        "loc_x": d["LOC_X"].astype(float), "loc_y": d["LOC_Y"].astype(float),
    })
    out["distance"] = np.round(np.hypot(out["loc_x"], out["loc_y"]) / 10.0, 1)
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2016-17"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()
    season, season_type = args.season, args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    if season >= NOT_NEEDED_FROM:
        print(f"[INFO] {season}: the live play-by-play has exact distances; no shot chart needed")
        return 0

    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    team_dir = os.path.join(raw_dir, "shot_chart_teams")
    os.makedirs(team_dir, exist_ok=True)
    out_path = os.path.join(raw_dir, "nba_shot_chart.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", f"nba_shot_chart_{season}_{season_type_slug}.json")

    team_ids = sorted(t["id"] for t in static_teams.get_teams())
    fetched = 0
    for tid in team_ids:
        path = os.path.join(team_dir, f"{tid}.parquet")
        if os.path.exists(path):
            continue
        t = fetch_team(tid, season, season_type)
        t.to_parquet(path + ".tmp", index=False)
        os.replace(path + ".tmp", path)
        fetched += 1
        print(f"[INFO] {season}: team {tid} {len(t)} shots", flush=True)
        time.sleep(SLEEP)

    parts = [pd.read_parquet(os.path.join(team_dir, f"{tid}.parquet")) for tid in team_ids]
    shots = pd.concat(parts, ignore_index=True)[COLS]

    problems = []
    per_team = shots.groupby("team_id").size().reindex(team_ids, fill_value=0)
    short = per_team[per_team < MIN_SHOTS_PER_TEAM]
    if season_type == "Regular Season" and season not in ("2019-20", "2020-21") and len(short):
        problems.append(f"{len(short)} teams with under {MIN_SHOTS_PER_TEAM} shots: {short.to_dict()}")
    dup = int(shots.duplicated(["game_id", "event_num"]).sum())
    if dup > 0.001 * len(shots):
        problems.append(f"{dup} shots share a game and event number")

    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump({"generated_at_utc": datetime.now(timezone.utc).isoformat(), "season": season,
                   "season_type": season_type, "ok": not problems, "shots": len(shots),
                   "teams_fetched_this_run": fetched, "problems": problems}, f, indent=2)
    if problems:
        raise ShotChartError("; ".join(problems))
    shots.to_parquet(out_path + ".tmp", index=False)
    os.replace(out_path + ".tmp", out_path)
    print(f"[OK] Wrote nba_shot_chart: {out_path} ({len(shots)} shots)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
