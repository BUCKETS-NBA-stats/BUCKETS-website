"""
scripts/ingest/nba_opponents.py

Inputs for the playoffs' opponent adjustment (docs/playoffs_plan.md): each player's minutes against
each opponent, and each team's regular-season defence.

    nba_player_opponents.parquet  PLAYER_ID, GAME_ID, TEAM, OPP, MIN   (NBA.com player game log)
    nba_opponent_defense.parquet  TEAM, DEF_RATING, POSS               (NBA.com team advanced stats,
                                                                        the same season's regular season)
    nba_play_in_minutes.parquet   PLAYER_ID, TEAM, MIN                  (NBA.com play-in game log; empty
                                                                        before 2019-20)

NBA.com's playoff play types include some play-in games (Portland's, 2019-20): staging takes them out
with the play-in minutes (scripts/stage/build_stage_season.py).

Written to assets/data/raw/{season}/playoffs/. Four requests.

Usage:
    .venv/Scripts/python scripts/ingest/nba_opponents.py --season 2024-25 --season-type Playoffs
"""

import argparse
import os
import sys

import pandas as pd
from nba_api.stats.endpoints import leaguedashteamstats, leaguegamelog

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_playtypes import atomic_write_parquet, ensure_dir, with_retries  # noqa: E402
from scripts.ingest.nba_tracking_posted import held_back_games  # noqa: E402


def fetch_player_opponents(season: str, season_type: str) -> pd.DataFrame:
    """One row per player per game: his team, the opponent and his minutes."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="P").get_data_frames()[0]
    g = with_retries(_call, "NBA player game log")
    # Games NBA.com hasn't posted tracking data for yet are left out (nba_tracking_posted.py)
    slug = "regular" if season_type == "Regular Season" else "playoffs"
    held = held_back_games(os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug))
    g = g[~g["GAME_ID"].astype(str).str.zfill(10).isin(held)]
    # MATCHUP is "GSW vs. HOU" (home) or "GSW @ HOU" (away): the opponent is the last word
    out = pd.DataFrame({
        "PLAYER_ID": g["PLAYER_ID"].astype("int64"),
        "GAME_ID":   g["GAME_ID"].astype(str),
        "TEAM":      g["TEAM_ABBREVIATION"],
        "OPP":       g["MATCHUP"].str.split().str[-1],
        "MIN":       pd.to_numeric(g["MIN"], errors="coerce").fillna(0.0),
    })
    bad = out["OPP"].eq(out["TEAM"]) | out["OPP"].isna()
    if bad.any():
        raise ValueError(f"{int(bad.sum())} game-log rows with no opponent in MATCHUP")
    return out


def fetch_regular_season_defense(season: str) -> pd.DataFrame:
    """Each team's regular-season defensive rating (points allowed per 100 possessions) and possessions."""
    def _call() -> pd.DataFrame:
        return leaguedashteamstats.LeagueDashTeamStats(
            season=season, season_type_all_star="Regular Season", measure_type_detailed_defense="Advanced",
            per_mode_detailed="Totals").get_data_frames()[0]
    t = with_retries(_call, "NBA team advanced stats (regular season)")
    ids = leaguegamelog.LeagueGameLog(season=season, season_type_all_star="Regular Season",
                                      player_or_team_abbreviation="T").get_data_frames()[0]
    abbr = ids.drop_duplicates("TEAM_ID").set_index("TEAM_ID")["TEAM_ABBREVIATION"]
    out = pd.DataFrame({
        "TEAM":       t["TEAM_ID"].map(abbr),
        "DEF_RATING": pd.to_numeric(t["DEF_RATING"], errors="coerce"),
        "POSS":       pd.to_numeric(t["POSS"], errors="coerce"),
    })
    if out.isna().any().any() or len(out) != 30:
        raise ValueError(f"Regular-season defence: expected 30 complete team rows, got {len(out)}")
    return out


def fetch_play_in_minutes(season: str) -> pd.DataFrame:
    """Each player's play-in minutes and team (none before 2019-20)."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star="PlayIn",
                                           player_or_team_abbreviation="P").get_data_frames()[0]
    g = with_retries(_call, "NBA play-in game log")
    if g.empty:
        return pd.DataFrame({"PLAYER_ID": pd.Series(dtype="int64"), "TEAM": pd.Series(dtype=str),
                             "MIN": pd.Series(dtype=float)})
    g = g.assign(MIN=pd.to_numeric(g["MIN"], errors="coerce").fillna(0.0))
    return (g.groupby(["PLAYER_ID", "TEAM_ABBREVIATION"], as_index=False)["MIN"].sum()
            .rename(columns={"TEAM_ABBREVIATION": "TEAM"})
            .astype({"PLAYER_ID": "int64"}))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='"Playoffs"')
    args = parser.parse_args()
    if args.season_type != "Playoffs":
        raise SystemExit("nba_opponents.py is for the playoffs only")

    out_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", args.season, "playoffs")
    ensure_dir(out_dir)

    opp = fetch_player_opponents(args.season, args.season_type)
    defense = fetch_regular_season_defense(args.season)
    play_in = fetch_play_in_minutes(args.season)
    missing = sorted(set(opp["OPP"]) - set(defense["TEAM"]))
    if missing:
        raise ValueError(f"Opponents with no regular-season defence: {missing}")

    atomic_write_parquet(opp, os.path.join(out_dir, "nba_player_opponents.parquet"))
    atomic_write_parquet(defense, os.path.join(out_dir, "nba_opponent_defense.parquet"))
    atomic_write_parquet(play_in, os.path.join(out_dir, "nba_play_in_minutes.parquet"))
    print(f"[OK]   Written: nba_player_opponents.parquet ({len(opp)} player-games, "
          f"{opp['OPP'].nunique()} opponents), nba_opponent_defense.parquet (30 teams) and "
          f"nba_play_in_minutes.parquet ({len(play_in)} players)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
