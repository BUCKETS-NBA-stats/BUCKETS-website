"""
scripts/analysis/onball_volume_before_after.py

Before/after report for step 9 of docs/2026-12-03_baseline_refinement_plan.md: Total PC with Floor raising
(before) against Total PC with the on-ball volume part (after), from two folders of season CSVs.

Output: docs/onball_volume_before_after.md
Analysis only. Does NOT modify the pipeline.
"""

import argparse
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
OUT_DOC = os.path.join(REPO_ROOT, "docs", "onball_volume_before_after.md")
POSS_MIN = 600
BEFORE_TOT = "Total rPC/75 (floor raising adj.)"
BEFORE_OB = "On-ball rPC/75 (floor raising adj.)"


def load(folder: str, year: int) -> pd.DataFrame:
    return pd.read_csv(os.path.join(folder, f"league-table-{year}.csv"))


def main() -> int:
    ap = argparse.ArgumentParser(description="Step 9 before/after: Floor raising vs the on-ball volume part.")
    ap.add_argument("--before", required=True, help="Folder with the season CSVs before the change")
    ap.add_argument("--after", default=os.path.join(REPO_ROOT, "assets", "data", "season"))
    ap.add_argument("--report-year", type=int, default=2025, help="CSV year for the player tables")
    ap.add_argument("--out", default=OUT_DOC)
    args = ap.parse_args()

    years = sorted(int(f[13:17]) for f in os.listdir(args.after)
                   if f.startswith("league-table-") and f.endswith(".csv")
                   and os.path.exists(os.path.join(args.before, f)))
    rows = []
    for y in years:
        b, a = load(args.before, y), load(args.after, y)
        m = b.merge(a, on="Player", suffixes=("_b", "_a"))
        q = m[m["Possessions_a"] >= POSS_MIN]
        rows.append({
            "season": f"{y - 1}-{str(y)[2:]}", "players": len(q),
            "sd_b": q[BEFORE_TOT].std(), "sd_a": q["Total rPC/75"].std(),
            "rho": q[BEFORE_TOT].rank().corr(q["Total rPC/75"].rank()),
            "vol_lo": (q["On-ball rPC/75_a"] - q["On-ball rPC/75_b"].fillna(0)).min(),
            "vol_hi": (q["On-ball rPC/75_a"] - q["On-ball rPC/75_b"].fillna(0)).max(),
            "ob_new": int((q["Has data? On-ball_a"] & ~q["Has data? On-ball_b"]).sum()),
        })
    R = pd.DataFrame(rows)
    print(f"[INFO] {len(R)} seasons compared")

    y = args.report_year
    m = load(args.before, y).merge(load(args.after, y), on="Player", suffixes=("_b", "_a"))
    q = m[m["Possessions_a"] >= POSS_MIN].copy()
    q["vol"] = q["On-ball rPC/75_a"] - q["On-ball rPC/75_b"].fillna(0)
    q["d"] = q["Total rPC/75"] - q[BEFORE_TOT]
    q["rank_b"] = q[BEFORE_TOT].rank(ascending=False).astype(int)
    q["rank_a"] = q["Total rPC/75"].rank(ascending=False).astype(int)

    L = []
    a = L.append
    a("# On-ball volume part: before and after")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/onball_volume_before_after.py`  ")
    a("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9")
    a("")
    a("Before: Total PC with the Floor raising column. After: Total PC with the on-ball volume part inside On-ball "
      f"PC. Players with at least {POSS_MIN} possessions.")
    a("")
    a("## By season")
    a("")
    a("| Season | Players | Total rPC/75 SD before | After | Rank correlation | Volume part per 75, lowest | Highest | "
      "On-ball data, newly shown |")
    a("|---|---|---|---|---|---|---|---|")
    for _, x in R.iterrows():
        a(f"| {x['season']} | {x['players']} | {x['sd_b']:.2f} | {x['sd_a']:.2f} | {x['rho']:.3f} | "
          f"{x['vol_lo']:+.2f} | {x['vol_hi']:+.2f} | {x['ob_new']} |")
    a("")
    a(f"## {y - 1}-{str(y)[2:]}")
    a("")
    a("On-ball PC per 75 before is without Floor raising; the volume part is the change in On-ball PC.")
    a("")
    a("| Player | Tm | On-ball plays per 75 | On-ball rPC/75 before | Floor raising rPC/75 | Volume part | "
      "On-ball rPC/75 after | Total rPC/75 before | After | Rank before | After |")
    a("|---|---|---|---|---|---|---|---|---|---|---|")
    top = q.sort_values("Total rPC/75", ascending=False).head(25)
    for _, x in top.iterrows():
        a(f"| {x['Player']} | {x['Tm_a']} | {x['On-ball Plays/75_a']:.1f} | {x['On-ball rPC/75_b']:+.2f} | "
          f"{x['Floor raising rPC/75']:+.2f} | {x['vol']:+.2f} | {x['On-ball rPC/75_a']:+.2f} | {x[BEFORE_TOT]:+.2f} | "
          f"{x['Total rPC/75']:+.2f} | {x['rank_b']} | {x['rank_a']} |")
    a("")
    a("**Largest changes in Total rPC/75**")
    a("")
    a("| Player | Tm | On-ball plays per 75 | Floor raising rPC/75 | Volume part | Change |")
    a("|---|---|---|---|---|---|")
    mv = pd.concat([q.nsmallest(8, "d"), q.nlargest(8, "d")])
    for _, x in mv.iterrows():
        fr = x["Floor raising rPC/75"]
        a(f"| {x['Player']} | {x['Tm_a']} | {x['On-ball Plays/75_a']:.1f} | "
          f"{'—' if pd.isna(fr) else f'{fr:+.2f}'} | {x['vol']:+.2f} | {x['d']:+.2f} |")
    a("")

    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    os.replace(tmp, args.out)
    print(f"[OK] Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
