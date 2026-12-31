"""
scripts/ingest/nba_team_net_rating.py

Each team's regular-season net rating (points scored minus points allowed per 100 possessions), for the
title baseline (scripts/calculate/title_baseline.py): each player counts with his latest team's net rating.

    nba_team_net_rating.parquet  TEAM_ID, TEAM_NAME, NET_RATING, POSS   (NBA.com team advanced stats)

Written to assets/data/raw/{season}/regular/. One request. The current season's numbers include the newest
night even where its tracking data isn't posted yet (nba_tracking_posted.py); one night barely moves them.

Usage:
    .venv/Scripts/python scripts/ingest/nba_team_net_rating.py --season 2024-25 --season-type "Regular Season"
"""

import argparse
import os
import sys

import pandas as pd
from nba_api.stats.endpoints import leaguedashteamstats

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_playtypes import atomic_write_parquet, ensure_dir, with_retries  # noqa: E402

OUT_NAME = "nba_team_net_rating.parquet"


def fetch_net_rating(season: str) -> pd.DataFrame:
    """Each team's regular-season net rating and possessions."""
    def _call() -> pd.DataFrame:
        return leaguedashteamstats.LeagueDashTeamStats(
            season=season, season_type_all_star="Regular Season", measure_type_detailed_defense="Advanced",
            per_mode_detailed="Totals").get_data_frames()[0]
    t = with_retries(_call, "NBA team advanced stats (regular season)")
    out = pd.DataFrame({
        "TEAM_ID":    pd.to_numeric(t["TEAM_ID"], errors="coerce").astype("Int64"),
        "TEAM_NAME":  t["TEAM_NAME"],
        "NET_RATING": pd.to_numeric(t["NET_RATING"], errors="coerce"),
        "POSS":       pd.to_numeric(t["POSS"], errors="coerce"),
    })
    if out.isna().any().any() or len(out) != 30:
        raise ValueError(f"Team net ratings: expected 30 complete team rows, got {len(out)}")
    return out.astype({"TEAM_ID": "int64"})


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='"Regular Season"')
    args = parser.parse_args()
    if args.season_type != "Regular Season":
        raise SystemExit("nba_team_net_rating.py is for the regular season only")

    out_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", args.season, "regular")
    ensure_dir(out_dir)
    out = fetch_net_rating(args.season)
    atomic_write_parquet(out, os.path.join(out_dir, OUT_NAME))
    print(f"[OK]   Written: {OUT_NAME} (30 teams, net rating {out['NET_RATING'].min():+.1f} to "
          f"{out['NET_RATING'].max():+.1f})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
