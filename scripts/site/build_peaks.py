"""
scripts/site/build_peaks.py

Writes assets/data/all-time-peaks.csv for the All-time peaks page: one row per player, his regular
seasons' Total rPC/g from best to worst and the average of his five best (a player with fewer than five
seasons counts the missing ones as 0). Worked out here from the full-precision combined CSV, so the page
only shows it.

    python scripts/site/build_peaks.py

Columns:
    Player
    5 best seasons                   average Total rPC/g of his five best seasons
    Seasons                          how many regular seasons he has
    Season {n} rPC/g, Season {n} year, Season {n} estimated share
                                     his nth best season (n = 1 .. the most any player has): Total rPC/g,
                                     the season, and its "Estimated play-type share" (for the mark on
                                     partly estimated seasons). Blank past his last season.
Numbers are rounded the way the page shows them (build_site_csv.round_like_page): rPC/g to 2 digits,
the estimated share to 1.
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
BEST_N = 5


def peaks(master: pd.DataFrame) -> pd.DataFrame:
    """One row per player from the combined CSV (master order kept for ties, as the page's sort did)."""
    rs = master[(master["Season type"].fillna("RS") == "RS") & master["Player"].notna() & master[VALUE].notna()]
    rs = rs[["Player", "Year", VALUE, EST]].reset_index(drop=True)
    rs = rs.sort_values(VALUE, ascending=False, kind="mergesort")
    rs["n"] = rs.groupby("Player", sort=False).cumcount() + 1
    best = (rs[rs["n"] <= BEST_N].groupby("Player")[VALUE].sum() / BEST_N).rename("5 best seasons")
    count = rs.groupby("Player").size().rename("Seasons")
    wide = {}
    for n in range(1, int(rs["n"].max()) + 1):
        s = rs[rs["n"] == n].set_index("Player")
        wide[f"Season {n} rPC/g"] = round_like_page(s[VALUE], 2)
        wide[f"Season {n} year"] = s["Year"]
        wide[f"Season {n} estimated share"] = round_like_page(s[EST].astype(float), 1)
    out = pd.concat([round_like_page(best, 2), count, pd.DataFrame(wide)], axis=1).reset_index()
    out = out.rename(columns={"index": "Player"})
    return out.sort_values(["5 best seasons", "Player"], ascending=[False, True], kind="mergesort")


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
                         usecols=["Player", "Year", "Season type", VALUE, EST], float_precision="round_trip")
    out = peaks(master)
    tmp = dst + ".tmp"
    out.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, dst)
    print(f"[OK]   Written: {args.output} ({len(out)} players, {os.path.getsize(dst) / 1e3:.0f} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
