"""
scripts/site/build_site_data.py

Writes the data files the website's stat pages load, from the full-precision combined CSVs. Every number
is rounded to the digits the tables show (build_site_csv.py), so the pages only display what they read.

    python scripts/site/build_site_data.py

Writes, for each season type (SEASON_TYPES; the playoffs' files end in "-playoffs"):
    assets/data/league-table-site.csv     every season, one row per player-season (Player Career and
                                          All-time leaders, which show seasons from every year)
    assets/data/site/{season}.csv         one season of the same (League, Team, Player Snapshot)
    assets/data/site/{season}-shots.csv   one season of the shot chart file (Player Snapshot)
    assets/data/site/index.json           {"seasons": [...], "players": {player: [seasons]}}: the seasons,
                                          and each player's seasons with the type's snapshot minimum of
                                          possessions (the Player Snapshot's menus)
    assets/data/site/colour-ranges.json   {"min_poss": .., "trim": .., "ranges": {column: [lo, hi]}}: each
                                          column's colour scale, from player-seasons with the type's colour
                                          minimum of possessions across all seasons, from its TRIM to its
                                          1 - TRIM percentile (rounded values, as the page shows them).
                                          Columns where lo == hi have none.
    assets/data/site/overview-scale.json  {"min_poss": .., "ranges": {column: [lo, hi, centre]}}: the
                                          Player Snapshot overview's scale for each OVERVIEW_COLUMNS column,
                                          over the regular season's colour-scale player-seasons (rounded
                                          values, as the page shows them): the lowest and highest value (the
                                          bar's two ends) and its centre (the line the bars start from: 0 for
                                          rPC, the median for creation usage). "volume_top": the highest
                                          creation usage among the overview's other rows (On-ball, Space,
                                          Crash, Connect, Transition, Scoring, Playmaking), the end of their
                                          volume bars (Overall's is Total creation usage's highest). Regular
                                          season only: the playoffs' overview uses it too
e.g. assets/data/site/2024-25-playoffs.csv, assets/data/site/index-playoffs.json.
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
COLOUR_TRIM = 0.02          # a few extreme seasons don't wash out the rest
# Season type in the CSVs -> file suffix, colour minimum (the League table's default too) and snapshot
# minimum (the Player Career page's too). The playoffs' minimums come from docs/playoffs_plan.md: below
# 150 possessions a player's playoff numbers bear no relation to his regular season.
SEASON_TYPES = {
    "RS":       {"suffix": "",          "colour_min_poss": 1000, "snapshot_min_poss": 600},
    "Playoffs": {"suffix": "-playoffs", "colour_min_poss": 300,  "snapshot_min_poss": 150},
}


# The Player Snapshot's overview: each row's bar starts from its centre (0 for rPC, the median for creation
# usage) and runs to the right up to the highest regular season with the colour minimum of possessions, or to
# the left down to the lowest (the playoffs' overview uses the same scale)
OVERVIEW_COLUMNS = ["Total creation usage"] + [
    f"{c} rPC/{u}" for c in ("Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
                             "Transition", "Scoring", "Playmaking") for u in ("g", "36", "75")]

# The overview's volume bars below Overall: one scale for all of them, up to the highest of these
VOLUME_COLUMNS = [f"{c} creation usage" for c in ("On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
                                                    "Transition", "Scoring", "Playmaking")]


def read_full(path: str) -> pd.DataFrame:
    return pd.read_csv(path, keep_default_na=False, na_values=[""], low_memory=False,
                       dtype={k: str for k in KEYS}, float_precision="round_trip")


def colour_ranges(frames: list[pd.DataFrame], poss: pd.Series, min_poss: float) -> dict[str, list[float]]:
    """Each numeric column's colour scale over rows with min_poss+ possessions. Picks the values at
    round(q * (n - 1)) in the sorted list, halves rounded up like the page's Math.round."""
    ok = poss >= min_poss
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


def overview_scale(df: pd.DataFrame, min_poss: float) -> dict[str, list[float]]:
    """For each OVERVIEW_COLUMNS column over rows with min_poss+ possessions: [lowest, highest, centre (0 for
    rPC, the median for creation usage, picked as colour_ranges picks percentiles)]."""
    ok = df["Possessions"] >= min_poss
    out = {}
    for col in OVERVIEW_COLUMNS:
        vals = df.loc[ok, col].dropna().astype(float).sort_values().to_numpy()
        if not len(vals) or vals[0] >= vals[-1]:
            continue
        at = lambda q: float(vals[math.floor(q * (len(vals) - 1) + 0.5)])
        centre = at(0.5) if "rPC" not in col else 0.0
        out[col] = [float(vals[0]), float(vals[-1]), centre]
    return out


def volume_top(df: pd.DataFrame, min_poss: float) -> float:
    """The highest creation usage in any VOLUME_COLUMNS column over rows with min_poss+ possessions."""
    return float(df.loc[df["Possessions"] >= min_poss, VOLUME_COLUMNS].max().max())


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

    kinds = master["Season type"].str.strip()
    unknown = sorted(set(kinds) - set(SEASON_TYPES))
    if unknown:
        print(f"[ERROR] Season types with no site files: {unknown}")
        return 1
    site_dir = os.path.join(out_dir, "site")
    size = lambda f: os.path.getsize(os.path.join(site_dir, f)) / 1e6
    for kind, st in SEASON_TYPES.items():
        sfx = st["suffix"]
        of_kind = (kinds == kind).to_numpy()
        m, sh = master[of_kind], shots[of_kind]
        if not len(m):
            continue
        write_csv(m, os.path.join(out_dir, f"league-table-site{sfx}.csv"))
        seasons = sorted(m["Year"].str.strip().unique())
        for season in seasons:
            rows = (m["Year"].str.strip() == season).to_numpy()
            write_csv(m[rows], os.path.join(site_dir, f"{season}{sfx}.csv"))
            write_csv(sh[rows], os.path.join(site_dir, f"{season}{sfx}-shots.csv"))

        snap = m[m["Possessions"] >= st["snapshot_min_poss"]]
        players = {name: sorted(g["Year"].str.strip().unique()) for name, g in snap.groupby("Player")}
        write_json({"seasons": seasons, "players": dict(sorted(players.items()))},
                   os.path.join(site_dir, f"index{sfx}.json"))

        ranges = colour_ranges([m, sh], m["Possessions"], st["colour_min_poss"])
        write_json({"min_poss": st["colour_min_poss"], "trim": COLOUR_TRIM, "ranges": ranges},
                   os.path.join(site_dir, f"colour-ranges{sfx}.json"))
        if not sfx:
            scale = overview_scale(m, st["colour_min_poss"])
            missing = [c for c in OVERVIEW_COLUMNS if c not in scale]
            if missing:
                print(f"[ERROR] No scale for the overview: {missing}")
                return 1
            write_json({"min_poss": st["colour_min_poss"], "ranges": scale,
                        "volume_top": volume_top(m, st["colour_min_poss"])},
                       os.path.join(site_dir, "overview-scale.json"))

        last = seasons[-1] + sfx
        print(f"[OK]   Written ({kind}): league-table-site{sfx}.csv "
              f"({os.path.getsize(os.path.join(out_dir, f'league-table-site{sfx}.csv')) / 1e6:.1f} MB), "
              f"{len(seasons)} season files (latest {size(last + '.csv'):.2f} MB + {size(last + '-shots.csv'):.2f} MB shots), "
              f"index{sfx}.json ({len(players)} players, {size(f'index{sfx}.json') * 1e3:.0f} KB), "
              f"colour-ranges{sfx}.json ({len(ranges)} columns, {size(f'colour-ranges{sfx}.json') * 1e3:.0f} KB)"
              + ("" if sfx else f", overview-scale.json ({size('overview-scale.json') * 1e3:.1f} KB)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
