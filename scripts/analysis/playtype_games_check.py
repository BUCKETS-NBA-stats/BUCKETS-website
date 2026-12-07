"""
scripts/analysis/playtype_games_check.py

Checks how much of each player's scoring NBA.com's play-type data covers, and whether staging closes
the gap: estimating traded players' missing team stints (build_stage_season.estimate_missing_stints)
and filling games missing from NBA.com's data (scale_playtypes_to_games).

For each season: play-type points / box-score points, league-wide and for players with 300+ points,
split into players who changed teams and everyone else, as reported and after staging; and which play
types return only one team's row for traded players.

With --backtest, takes seasons with complete rows (e.g. 2021-22, 2022-23), keeps only each traded
player's first-team row in spot-up, transition, cut, putbacks and misc, as NBA.com now does, and
compares staging's estimates with the real rows.

Usage:
    .venv/Scripts/python.exe scripts/analysis/playtype_games_check.py
    .venv/Scripts/python.exe scripts/analysis/playtype_games_check.py --seasons 2024-25 2025-26
    .venv/Scripts/python.exe scripts/analysis/playtype_games_check.py --backtest --seasons 2021-22 2022-23
"""

import argparse
import glob
import os
import sys

import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO_ROOT)

from scripts.stage.build_stage_season import (estimate_missing_stints, one_row_play_types,  # noqa: E402
                                              scale_playtypes_to_games)


def check(season: str) -> str:
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    pt = pd.read_parquet(os.path.join(raw, "nba_playtypes.parquet"))
    trad = pd.read_parquet(os.path.join(raw, "nba_traditional_totals.parquet")).drop_duplicates("PLAYER_ID")
    trad = trad.set_index("PLAYER_ID")
    box_pts = trad["PTS"]
    tg = pd.read_parquet(os.path.join(raw, "nba_player_team_games.parquet"))
    tt = pd.read_parquet(os.path.join(raw, "nba_playtypes_team.parquet"))
    traded = pd.Series(trad.index.isin(tg.groupby("PLAYER_ID").size().loc[lambda n: n > 1].index), index=trad.index)
    one_team = one_row_play_types(pt, "PLAYER_ID", tg)
    done = scale_playtypes_to_games(estimate_missing_stints(pt, "PLAYER_ID", tg, tt), "PLAYER_ID", tg, tt)

    out = []
    for label, df in [("as reported", pt), ("after staging", done)]:
        p = df.groupby("PLAYER_ID")["PTS"].sum().reindex(trad.index).fillna(0.0)
        q = box_pts >= 300
        r = p / box_pts
        out.append(f"{label}: league {p.sum() / box_pts.sum():.3f}, traded median {r[q & traded].median():.3f}, "
                   f"others median {r[q & ~traded].median():.3f}")
    return f"{season}  one team only: {', '.join(one_team) or 'none'}\n    " + "\n    ".join(out)


BACKTEST_TYPES = ["Spotup", "Transition", "Cut", "OffRebound", "Misc"]


def backtest(season: str) -> str:
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    pt = pd.read_parquet(os.path.join(raw, "nba_playtypes.parquet"))
    tg = pd.read_parquet(os.path.join(raw, "nba_player_team_games.parquet"))
    tt = pd.read_parquet(os.path.join(raw, "nba_playtypes_team.parquet"))
    first = tg.sort_values("FIRST_GAME_DATE").drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["TEAM_ID"]
    traded = tg.groupby("PLAYER_ID").size().loc[lambda n: n > 1].index
    drop = (pt["PLAY_TYPE"].isin(BACKTEST_TYPES) & pt["PLAYER_ID"].isin(traded)
            & (pt["TEAM_ID"] != pt["PLAYER_ID"].map(first)))
    truth, sim = pt[drop], pt[~drop]
    est = estimate_missing_stints(sim, "PLAYER_ID", tg, tt)
    est = est[est["EST"].fillna(False).astype(bool)]
    k = ["PLAYER_ID", "PLAY_TYPE", "TEAM_ID"]
    lines = [f"{season} backtest: {len(truth)} real later-team rows dropped, {len(est)} stints estimated"]
    for c in ["POSS", "PTS"]:
        j = pd.concat([truth.groupby(k)[c].sum().rename("true"), est.groupby(k)[c].sum().rename("est")],
                      axis=1, join="inner")
        lines.append(f"  {c}: stints with a real row {len(j)}, typical miss "
                     f"{(j['est'] - j['true']).abs().sum() / j['true'].sum():.0%}, "
                     f"all estimates / all dropped rows {est[c].sum() / truth[c].sum():.2f}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Play-type coverage of box-score points, before and after scaling.")
    parser.add_argument("--seasons", nargs="*", default=None, help="Seasons, e.g. 2024-25 (default: all)")
    parser.add_argument("--backtest", action="store_true", help="Test the estimates on seasons with complete rows")
    args = parser.parse_args()
    seasons = args.seasons or sorted(os.path.basename(os.path.dirname(os.path.dirname(p)))
                                     for p in glob.glob(os.path.join(REPO_ROOT, "assets", "data", "raw", "*",
                                                                     "regular", "nba_playtypes.parquet")))
    for s in seasons:
        print(backtest(s) if args.backtest else check(s))


if __name__ == "__main__":
    main()
