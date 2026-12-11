"""
scripts/site/build_peaks.py

Writes assets/data/all-time-peaks.csv for the All-time peaks page: for each season type, one row per
player with his seasons' Total rPC/g from best to worst, and his best span of seasons for each span
the page's Span menu offers. Worked out here from the full-precision combined CSV, so the page only
shows it.

    python scripts/site/build_peaks.py

Which seasons count: those with the League table's minimum of possessions (1,000 in the regular
season, 300 in the playoffs).

Spans:
    top-N      his N best seasons by Total rPC/g, whenever they came (N = 1, 3, 5, 7)
    stretch-N  N seasons in a row (N = 3, 5, 7); we take his best. One year may fall between them,
               so a stretch covers N or N + 1 years: in the regular season a season that doesn't
               count, in the playoffs a year he played 2 playoff games or fewer (or none).
               A playoff run of 3+ games that doesn't count ends a stretch.
A player with fewer than N seasons that count (or no such stretch) isn't listed for that span.

How a span's seasons are summed up:
    Regular season  the average of the seasons' Total rPC/g
    Playoffs        all the runs' rPC added up, divided by all their games, so longer runs count
                    for more

Columns (one row per season type and player with a season that counts):
    Season type                      RS or Playoffs
    Player
    Seasons                          how many of his seasons count
    top-1 .. top-7, stretch-3 .. stretch-7
                                     the span's Total rPC/g, summed up as above; blank where he has
                                     no such span
    stretch-3 from .. stretch-7 to   the stretch's first and last season
    Season {n} rPC/g, Season {n} year, Season {n} estimated share
                                     his nth best season that counts (n = 1 .. the most any player
                                     has): Total rPC/g, the season, and its "Estimated play-type share"
                                     (for the mark on partly estimated seasons). Blank past his last.
Rows are sorted by season type and player. Numbers are rounded the way the page shows them
(build_site_csv.round_like_page): rPC/g to 2 digits, the estimated share to 1.
"""

import argparse
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site_csv import round_like_page  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
VALUE = "Total rPC/g"
EST = "Estimated play-type share"
MIN_POSS = {"RS": 1000, "Playoffs": 300}        # as the League table (build_site_data.SEASON_TYPES)
TOP_N = (1, 3, 5, 7)
SKIP_MAX_GAMES = 2      # playoffs: a stretch may skip a year he played this many playoff games or fewer
STRETCH_N = (3, 5, 7)


def span_value(seasons: pd.DataFrame, kind: str) -> float:
    """The span's Total rPC/g: the seasons' average (regular season) or rPC over games (playoffs)."""
    if kind == "RS":
        return float(seasons[VALUE].mean())
    return float((seasons[VALUE] * seasons["Games"]).sum() / seasons["Games"].sum())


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
            if best is None or span_value(w, kind) > span_value(best, kind):
                best = w
        if best is not None:
            out[f"stretch-{n}"] = best
    return out


def peaks(master: pd.DataFrame) -> pd.DataFrame:
    rows = []
    spans = [f"top-{n}" for n in TOP_N] + [f"stretch-{n}" for n in STRETCH_N]
    for kind in ("RS", "Playoffs"):
        every = master[(master["Season type"] == kind) & master["Player"].notna()].copy()
        every["yr"] = every["Year"].str.strip().str[:4].astype(int) + 1
        games = {pl: dict(zip(g["yr"], g["Games"])) for pl, g in every.groupby("Player")}
        m = every[every[VALUE].notna() & (round_like_page(every["Possessions"], 0) >= MIN_POSS[kind])]
        for player, g in m.groupby("Player"):
            row = {"Season type": kind, "Player": player, "Seasons": len(g)}
            found = best_spans(g.sort_values("yr", kind="mergesort"), kind, games[player])
            for span in spans:
                row[span] = span_value(found[span], kind) if span in found else None
                if span.startswith("stretch") and span in found:
                    row[f"{span} from"] = found[span]["Year"].iloc[0].strip()
                    row[f"{span} to"] = found[span]["Year"].iloc[-1].strip()
            best = g.sort_values(VALUE, ascending=False, kind="mergesort")
            for i, (_, r) in enumerate(best.iterrows(), start=1):
                row[f"Season {i} rPC/g"] = r[VALUE]
                row[f"Season {i} year"] = r["Year"].strip()
                row[f"Season {i} estimated share"] = r[EST]
            rows.append(row)
    out = pd.DataFrame(rows)
    most = int(out["Seasons"].max())
    cols = ["Season type", "Player", "Seasons"] + spans + [
        f"{s} {end}" for s in spans if s.startswith("stretch") for end in ("from", "to")]
    for i in range(1, most + 1):
        cols += [f"Season {i} rPC/g", f"Season {i} year", f"Season {i} estimated share"]
    out = out.reindex(columns=cols)
    for c in out.columns:
        if c in spans or c.endswith(" rPC/g"):
            out[c] = round_like_page(out[c].astype(float), 2)
        elif c.endswith("estimated share"):
            out[c] = round_like_page(out[c].astype(float), 1)
    return out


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
                         usecols=["Player", "Year", "Season type", "Games", "Possessions", VALUE, EST],
                         float_precision="round_trip")
    out = peaks(master)
    tmp = dst + ".tmp"
    out.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, dst)
    print(f"[OK]   Written: {args.output} ({len(out)} rows, {os.path.getsize(dst) / 1e3:.0f} KB)")
    for kind, g in out.groupby("Season type", sort=False):
        print(f"[INFO] {kind}: " + ", ".join(f"{c} {int(g[c].notna().sum())}" for c in out.columns
                                              if c.startswith(("top-", "stretch-"))) + " players")
    return 0


if __name__ == "__main__":
    sys.exit(main())
