"""
scripts/site/build_site_data.py

Writes the data files the website's stat pages load, from the full-precision combined CSVs. Every number
is rounded to the digits the tables show (build_site_csv.py), so the pages only display what they read.

    python scripts/site/build_site_data.py

Writes:
    assets/data/league-table-site.csv     every season, one row per player-season (Player Career and
                                          All-time leaders, which show seasons from every year)
    assets/data/site/{season}.csv         one season of the same (League, Team, Player Snapshot)
    assets/data/site/{season}-shots.csv   one season of the shot chart file (Player Snapshot)
    assets/data/site/index.json           {"seasons": [...], "players": {player: [seasons]}}: the seasons,
                                          and each player's seasons with SNAPSHOT_MIN_POSS+ possessions
                                          (the Player Snapshot's menus)
    assets/data/site/colour-ranges.json   {"min_poss": .., "trim": .., "ranges": {column: [lo, hi]}}: each
                                          column's colour scale, from player-seasons with COLOUR_MIN_POSS+
                                          possessions across all seasons, from its TRIM to its 1 - TRIM
                                          percentile (rounded values, as the page shows them). Columns where
                                          lo == hi have none.
"""

import argparse
import json
import math
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site_csv import round_frame  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
KEYS = ["Player", "Year", "Season type", "Tm"]
COLOUR_MIN_POSS = 1000      # same player-seasons as the League and All-time leaders tables
COLOUR_TRIM = 0.02          # a few extreme seasons don't wash out the rest
SNAPSHOT_MIN_POSS = 600     # same seasons as the Player Career page


def read_full(path: str) -> pd.DataFrame:
    return pd.read_csv(path, keep_default_na=False, na_values=[""], low_memory=False,
                       dtype={k: str for k in KEYS}, float_precision="round_trip")


def colour_ranges(frames: list[pd.DataFrame], poss: pd.Series) -> dict[str, list[float]]:
    """Each numeric column's colour scale over rows with COLOUR_MIN_POSS+ possessions. Picks the values
    at round(q * (n - 1)) in the sorted list, halves rounded up like the page's Math.round."""
    ok = poss >= COLOUR_MIN_POSS
    out = {}
    for df in frames:
        for col in df.columns:
            if col in KEYS or df[col].dtype.kind not in "fi" or col in ("Games", "Minutes", "Possessions"):
                continue
            vals = df.loc[ok, col].dropna().astype(float).sort_values().to_numpy()
            if not len(vals):
                continue
            at = lambda q: float(vals[math.floor(q * (len(vals) - 1) + 0.5)])
            lo, hi = at(COLOUR_TRIM), at(1 - COLOUR_TRIM)
            if lo < hi:
                out[col] = [lo, hi]
    return out


def write_csv(df: pd.DataFrame, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, path)


def write_json(obj, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(tmp, path)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--master", default="assets/data/league-table-combined.csv")
    p.add_argument("--shot-chart", default="assets/data/shot-chart-combined.csv")
    p.add_argument("--out-dir", default="assets/data")
    args = p.parse_args()
    path = lambda x: x if os.path.isabs(x) else os.path.join(REPO_ROOT, x)
    for f in (args.master, args.shot_chart):
        if not os.path.exists(path(f)):
            print(f"[ERROR] Missing input: {path(f)}")
            return 1
    out_dir = path(args.out_dir)

    try:
        master = round_frame(read_full(path(args.master)))
        shots = round_frame(read_full(path(args.shot_chart)))
    except ValueError as e:
        print(f"[ERROR] {e}")
        return 1
    if len(master) != len(shots) or not (master[KEYS].to_numpy() == shots[KEYS].to_numpy()).all():
        print("[ERROR] The shot chart file's rows don't match the master's")
        return 1

    write_csv(master, os.path.join(out_dir, "league-table-site.csv"))
    seasons = sorted(master["Year"].str.strip().unique())
    site_dir = os.path.join(out_dir, "site")
    for season in seasons:
        rows = master["Year"].str.strip() == season
        write_csv(master[rows], os.path.join(site_dir, f"{season}.csv"))
        write_csv(shots[rows], os.path.join(site_dir, f"{season}-shots.csv"))

    snap = master[master["Possessions"] >= SNAPSHOT_MIN_POSS]
    players = {name: sorted(g["Year"].str.strip().unique()) for name, g in snap.groupby("Player")}
    write_json({"seasons": seasons, "players": dict(sorted(players.items()))}, os.path.join(site_dir, "index.json"))

    ranges = colour_ranges([master, shots], master["Possessions"])
    write_json({"min_poss": COLOUR_MIN_POSS, "trim": COLOUR_TRIM, "ranges": ranges},
               os.path.join(site_dir, "colour-ranges.json"))

    size = lambda f: os.path.getsize(os.path.join(site_dir, f)) / 1e6
    last = seasons[-1]
    print(f"[OK]   Written: league-table-site.csv ({os.path.getsize(os.path.join(out_dir, 'league-table-site.csv')) / 1e6:.1f} MB), "
          f"{len(seasons)} season files (latest {size(last + '.csv'):.2f} MB + {size(last + '-shots.csv'):.2f} MB shots), "
          f"index.json ({len(players)} players, {size('index.json') * 1e3:.0f} KB), "
          f"colour-ranges.json ({len(ranges)} columns, {size('colour-ranges.json') * 1e3:.0f} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
