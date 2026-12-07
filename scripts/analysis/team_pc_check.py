"""
scripts/analysis/team_pc_check.py

Step 10 of docs/2026-12-03_baseline_refinement_plan.md: do players' PC add up to their teams' points
above average?

For each team-season, add up player PC (season totals, from the season CSVs) and compare with the team's
points above the league average for its possessions. If PC counts every advantage once, the two should
match: league totals near zero and a slope near 1. A slope above 1 means PC spreads teams out more than
their scoring does, the sign of counting some advantages twice (docs/consistency_check.md, item E).

Teams: each player counts for the team NBA.com lists him with (his last team), on both sides, so a traded
player's points and PC go to the same team.

Output: docs/team_pc_check.md
Analysis only. Does NOT modify the pipeline.
"""

import argparse
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
OUT_DOC = os.path.join(REPO_ROOT, "docs", "team_pc_check.md")
SEASON_DIR = os.path.join(REPO_ROOT, "assets", "data", "season")
SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20", "2020-21",
           "2021-22", "2022-23", "2023-24", "2024-25", "2025-26"]
PARTS = ["On-ball", "Off-ball", "Transition", "Scoring", "Playmaking", "Total"]


def load_season(season: str, season_dir: str) -> pd.DataFrame:
    csv = pd.read_csv(os.path.join(season_dir, f"league-table-{int(season[:4]) + 1}.csv"))
    stg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    stg = stg[["Player", "nba_trad__TEAM_ABBREVIATION", "nba_trad__PTS", "nba_trad__MIN",
               "pbp__OffPoss"]].drop_duplicates("Player")
    d = csv.merge(stg, on="Player", how="left")
    miss = d["nba_trad__PTS"].isna().sum()
    if miss:
        print(f"[WARN] {season}: {miss} players without traditional totals, left out")
    d = d[d["nba_trad__PTS"].notna()].copy()
    # Possessions: pbpstats where present, else minutes x the league's possessions per minute
    have = d["pbp__OffPoss"].notna() & (d["pbp__OffPoss"] > 0)
    rate = d.loc[have, "pbp__OffPoss"].sum() / d.loc[have, "nba_trad__MIN"].sum()
    d["poss"] = np.where(have, d["pbp__OffPoss"], d["nba_trad__MIN"] * rate)
    d["team"] = d["nba_trad__TEAM_ABBREVIATION"]
    d["pts"] = d["nba_trad__PTS"]
    g = d["Games"].fillna(0)
    for p in PARTS:
        d[f"pc_{p}"] = d[f"{p} rPC/g"].fillna(0) * g
    d["season"] = season
    return d


def team_table(d: pd.DataFrame) -> pd.DataFrame:
    cols = ["pts", "poss"] + [f"pc_{p}" for p in PARTS]
    t = d.groupby(["season", "team"], as_index=False)[cols].sum()
    t["team_poss"] = t["poss"] / 5
    lg = d.groupby("season").agg(lg_pts=("pts", "sum"), lg_poss=("poss", "sum"))
    t = t.merge(lg, left_on="season", right_index=True)
    t["above"] = t["pts"] - t["lg_pts"] / (t["lg_poss"] / 5) * t["team_poss"]
    per100 = 100 / t["team_poss"]
    t["y_above"] = t["above"] * per100
    for p in PARTS:
        t[f"y_{p}"] = t[f"pc_{p}"] * per100
    return t


def fit(x: pd.Series, y: pd.Series) -> dict:
    b, a = np.polyfit(x, y, 1)
    r = y - (a + b * x)
    return {"slope": b, "intercept": a, "corr": np.corrcoef(x, y)[0, 1], "resid_sd": r.std(ddof=2)}


def main() -> int:
    ap = argparse.ArgumentParser(description="Step 10: player PC added up by team vs team points above average.")
    ap.add_argument("--season-dir", default=SEASON_DIR, help="Folder with league-table-YYYY.csv")
    ap.add_argument("--out", default=OUT_DOC, help="Markdown report path")
    args = ap.parse_args()

    D = pd.concat([load_season(s, args.season_dir) for s in SEASONS], ignore_index=True)
    T = team_table(D)
    print(f"[INFO] {len(T)} team-seasons, {len(D)} player-seasons")

    within = T.copy()
    for k in ["y_above"] + [f"y_{p}" for p in PARTS]:
        within[k] = T[k] - T.groupby("season")[k].transform("mean")
    f_all = fit(T["y_above"], T["y_Total"])
    f_in = {p: fit(within["y_above"], within[f"y_{p}"]) for p in PARTS}
    print(f"[INFO] Total PC on team points above average: slope {f_all['slope']:.2f}, "
          f"correlation {f_all['corr']:.2f}")

    lg = T.groupby("season").apply(
        lambda g: pd.Series({p: 100 * g[f"pc_{p}"].sum() / g["team_poss"].sum() for p in PARTS}),
        include_groups=False)

    L = []
    a = L.append
    a("# Do players' PC add up to their teams' points above average?")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/team_pc_check.py`  ")
    a("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 10")
    a("")
    a("For each team-season, we add up player PC (season totals) and compare it with the team's points above the "
      "league average for its possessions. Both are per 100 team possessions. Each player counts for the team "
      "NBA.com lists him with, on both sides. Players without pbpstats possessions get possessions from minutes. "
      f"{len(T)} team-seasons, {SEASONS[0]} to {SEASONS[-1]}.")
    a("")
    a("## League totals")
    a("")
    a("PC per 100 team possessions, added up across the league. Each part should be close to zero.")
    a("")
    a("| Season | " + " | ".join(PARTS) + " |")
    a("|---|" + "---|" * len(PARTS))
    for s, x in lg.iterrows():
        a(f"| {s} | " + " | ".join(f"{x[p]:+.2f}" for p in PARTS) + " |")
    a("")
    a("## Team totals against team points above average")
    a("")
    a("A slope of 1 means team PC moves one for one with team scoring. Above 1, PC spreads teams out more than "
      "their scoring does, which points to some advantages being counted twice.")
    a("")
    a(f"Total PC, all team-seasons: slope {f_all['slope']:.2f}, intercept {f_all['intercept']:+.2f}, correlation "
      f"{f_all['corr']:.2f}, residual SD {f_all['resid_sd']:.2f}. Team points above average: SD "
      f"{T['y_above'].std():.2f} per 100 possessions.")
    a("")
    a("Within each season (each season's league total taken out first), by part. The slopes of On-ball, Off-ball "
      "and Transition add up to Total's, as do Scoring and Playmaking.")
    a("")
    a("| Part | Slope | Correlation | Residual SD |")
    a("|---|---|---|---|")
    for p in PARTS:
        x = f_in[p]
        a(f"| {p} | {x['slope']:.2f} | {x['corr']:.2f} | {x['resid_sd']:.2f} |")
    a("")

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    os.replace(tmp, args.out)
    print(f"[OK] Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
