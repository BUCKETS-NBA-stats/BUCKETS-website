"""
scripts/site/build_peaks.py

Writes assets/data/all-time-peaks.csv for the All-time peaks page: for each season type and each span
the page's Span menu offers, one row per player with his best span of seasons and the League table's
Overall stats over those seasons. Worked out here from the full-precision combined CSV, so the page
only shows it.

    python scripts/site/build_peaks.py

Which seasons count: those with the League table's minimum of possessions (1,000 in the regular
season, 300 in the playoffs).

Spans:
    top-N      his N best seasons by Total rPC/g, whenever they came (N = 1, 3, 5, 7)
    stretch-N  N seasons in a row (N = 3, 5, 7); we take the one with the best Total rPC/g. One year
               may fall between them, so a stretch covers N or N + 1 years: in the regular season a
               season that doesn't count, in the playoffs a year he played 2 playoff games or fewer
               (or none). A playoff run of 3+ games that doesn't count ends a stretch.
A player with fewer than N seasons that count (or no such stretch) has no row for that span.

How a span's seasons are summed up, in both season types: his totals over those seasons, so each
season counts by how much he played in it.
    /g columns       each season weighted by its games (= all his rPC divided by all his games)
    creation usage   weighted by possessions (= all his plays divided by all his possessions)
    rORTG, rTOV      weighted by plays
    rTS              weighted by shots (scoring plays less scoring turnovers)
    rPE              weighted by passes (playmaking plays less bad passes)
The contexts' rPC/g add up to Total rPC/g, and rORTG is 100 x Total rPC/g / plays per game. rTS and
rPE are close to, not exactly, what we'd get from his pooled shots and passes: the season values
divide by the larger of his shots and his share of shots (docs/calculation_spec.md, "What drives
rPC"), and only his own shots are published. A season with no rPE (too few passes) is left out of it.

Columns (one row per season type, span and player):
    Season type         RS or Playoffs
    Span                top-1 .. top-7, stretch-3 .. stretch-7
    Player
    Seasons             the span's seasons, separated by spaces: best first (top-N) or in order (stretch-N)
    Estimated shares    each of those seasons' "Estimated play-type share", in the same order (for the
                        mark on partly estimated seasons)
    then the stats, named as in the combined CSV (STATS)
Rows are sorted by season type, span and player. Numbers are rounded the way the page shows them
(build_site_csv.py).
"""

import argparse
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site_csv import digits, round_like_page  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
VALUE = "Total rPC/g"
EST = "Estimated play-type share"
MIN_POSS = {"RS": 1000, "Playoffs": 300}        # as the League table (build_site_data.SEASON_TYPES)
TOP_N = (1, 3, 5, 7)
SKIP_MAX_GAMES = 2      # playoffs: a stretch may skip a year he played this many playoff games or fewer
STRETCH_N = (3, 5, 7)
# The League table's Overall stats (VIEWS.overall in assets/js/stat-tables.js), each with what a season's
# value is weighted by
STATS = {
    VALUE: "games",
    "Total creation usage": "possessions",
    "Total rORTG": "plays",
    "Total rPlays/g": "games",
    "Total rTS": "shots",
    "Total rPE": "passes",
    "Total rTOV": "plays",
    "On-ball rPC/g": "games",
    "Off-ball: Space rPC/g": "games",
    "Off-ball: Crash rPC/g": "games",
    "Off-ball: Connect rPC/g": "games",
    "Transition rPC/g": "games",
}
SPANS = [f"top-{n}" for n in TOP_N] + [f"stretch-{n}" for n in STRETCH_N]
PLAYS = ["Total Plays/g", "Scoring Plays/g", "Scoring Turnovers/g", "Playmaking Plays/g", "Playmaking Turnovers/g"]


def add_weights(seasons: pd.DataFrame) -> pd.DataFrame:
    """Season totals the stats are weighted by."""
    g = seasons["Games"]
    return seasons.assign(
        games=g,
        possessions=seasons["Possessions"],
        plays=seasons["Total Plays/g"] * g,
        shots=(seasons["Scoring Plays/g"] - seasons["Scoring Turnovers/g"]) * g,
        passes=(seasons["Playmaking Plays/g"] - seasons["Playmaking Turnovers/g"]) * g)


def span_value(seasons: pd.DataFrame, stat: str = VALUE) -> float | None:
    """The stat over the span: the seasons' values, each weighted as in STATS. Blank seasons are left
    out; None if every season is blank."""
    v = seasons[stat].to_numpy(float)
    has = ~np.isnan(v)
    weight = seasons[STATS[stat]].to_numpy(float)[has]
    if not weight.sum() > 0:
        return None
    return float((v[has] * weight).sum() / weight.sum())


def best_spans(seasons: pd.DataFrame, kind: str, games_by_yr: dict) -> dict:
    """One player's seasons that count (in year order) -> {span: the span's seasons}, his best of each.
    games_by_yr: his games in each year of this season type, counting or not."""
    out = {}
    by_value = seasons.sort_values(VALUE, ascending=False, kind="mergesort")
    for n in TOP_N:
        if len(seasons) >= n:
            out[f"top-{n}"] = by_value.head(n)
    for n in STRETCH_N:
        best = None
        for i in range(len(seasons) - n + 1):
            w = seasons.iloc[i:i + n]
            if w["yr"].iloc[-1] - w["yr"].iloc[0] > n:      # more than one year between them missing
                continue
            skipped = set(range(w["yr"].iloc[0], w["yr"].iloc[-1] + 1)) - set(w["yr"])
            if kind == "Playoffs" and any(games_by_yr.get(y, 0) > SKIP_MAX_GAMES for y in skipped):
                continue
            if best is None or span_value(w) > span_value(best):
                best = w
        if best is not None:
            out[f"stretch-{n}"] = best
    return out


def peaks(master: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for kind in ("RS", "Playoffs"):
        every = master[(master["Season type"] == kind) & master["Player"].notna()].copy()
        every["Year"] = every["Year"].str.strip()
        every["yr"] = every["Year"].str[:4].astype(int) + 1
        games = {pl: dict(zip(g["yr"], g["Games"])) for pl, g in every.groupby("Player")}
        m = add_weights(every[every[VALUE].notna()
                              & (round_like_page(every["Possessions"], 0) >= MIN_POSS[kind])])
        m[EST] = round_like_page(m[EST].astype(float), digits(EST)).fillna(0)
        m = m[["Player", "Year", "yr", EST, *STATS, *dict.fromkeys(STATS.values())]].copy()
        for player, g in m.groupby("Player"):
            for span, w in best_spans(g.sort_values("yr", kind="mergesort"), kind, games[player]).items():
                rows.append({"Season type": kind, "Span": span, "Player": player,
                             "Seasons": " ".join(w["Year"]),
                             "Estimated shares": " ".join(f"{v:g}" for v in w[EST]),
                             **{stat: span_value(w, stat) for stat in STATS}})
    out = pd.DataFrame(rows)
    for stat in STATS:
        out[stat] = round_like_page(out[stat].astype(float), digits(stat))
    order = {s: i for i, s in enumerate(SPANS)}
    return out.sort_values(["Season type", "Span", "Player"], kind="mergesort", ignore_index=True,
                           key=lambda c: c.map(order) if c.name == "Span" else c)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="assets/data/league-table-combined.csv", help="Full-precision combined CSV")
    p.add_argument("--output", default="assets/data/all-time-peaks.csv", help="Peaks CSV for the website")
    args = p.parse_args()
    src = args.input if os.path.isabs(args.input) else os.path.join(REPO_ROOT, args.input)
    dst = args.output if os.path.isabs(args.output) else os.path.join(REPO_ROOT, args.output)
    if not os.path.exists(src):
        print(f"[ERROR] Missing input: {src}")
        return 1
    master = pd.read_csv(src, keep_default_na=False, na_values=[""], low_memory=False,
                         dtype={"Player": str, "Year": str, "Season type": str, "Tm": str},
                         usecols=["Player", "Year", "Season type", "Games", "Possessions", EST, *STATS, *PLAYS],
                         float_precision="round_trip")
    out = peaks(master)
    tmp = dst + ".tmp"
    out.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, dst)
    print(f"[OK]   Written: {args.output} ({len(out)} rows, {os.path.getsize(dst) / 1e3:.0f} KB)")
    for kind, g in out.groupby("Season type", sort=False):
        n = g["Span"].value_counts()
        print(f"[INFO] {kind}: " + ", ".join(f"{s} {n.get(s, 0)}" for s in SPANS) + " players")
    return 0


if __name__ == "__main__":
    sys.exit(main())
