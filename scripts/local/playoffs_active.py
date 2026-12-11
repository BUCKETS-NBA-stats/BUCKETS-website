"""
scripts/local/playoffs_active.py

Whether the daily job (scripts/local/update.ps1) builds the season's playoffs: yes once NBA.com's playoff
game log has a game, until ACTIVE_DAYS after the last one (so late corrections to the Finals still come
in). Play-in games aren't in the playoff game log.

Exit code: 0 = build the playoffs, 1 = don't, 2 = couldn't tell (NBA.com didn't answer).

Usage:
    .venv/Scripts/python scripts/local/playoffs_active.py --season 2026-27
"""

import argparse
import datetime as dt
import os
import sys

import pandas as pd
from nba_api.stats.endpoints import leaguegamelog

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_playtypes import with_retries  # noqa: E402

ACTIVE_DAYS = 14


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2026-27"')
    parser.add_argument("--today", default=None, help="YYYY-MM-DD (default: today)")
    args = parser.parse_args()
    today = dt.date.fromisoformat(args.today) if args.today else dt.date.today()

    try:
        g = with_retries(lambda: leaguegamelog.LeagueGameLog(
            season=args.season, season_type_all_star="Playoffs",
            player_or_team_abbreviation="T").get_data_frames()[0], "NBA playoff game log")
    except Exception as e:  # noqa: BLE001
        print(f"[WARN] Couldn't read the playoff game log: {type(e).__name__}: {e}")
        return 2
    if g.empty:
        print(f"[INFO] {args.season} playoffs: no games yet")
        return 1
    last = pd.to_datetime(g["GAME_DATE"]).max().date()
    active = (today - last).days <= ACTIVE_DAYS
    print(f"[INFO] {args.season} playoffs: {g['GAME_ID'].nunique()} games, last on {last}; "
          f"{'building them' if active else f'over (more than {ACTIVE_DAYS} days ago)'}")
    return 0 if active else 1


if __name__ == "__main__":
    raise SystemExit(main())
