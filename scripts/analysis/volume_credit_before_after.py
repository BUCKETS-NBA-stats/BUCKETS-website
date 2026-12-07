"""
scripts/analysis/volume_credit_before_after.py

Before/after report for step 6 of docs/2026-12-03_baseline_refinement_plan.md: the shipped
master CSV (git HEAD by default) against the rebuilt one in the working tree.

Output: docs/volume_credit_before_after.md
"""

import argparse
import io
import os
import subprocess
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
MASTER = "assets/data/league-table-combined.csv"
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_before_after.md")
POSS_MIN = 600
CATS = [("Off-ball: Crash", "Crash (cut + putbacks)"), ("Transition", "Transition"),
        ("Off-ball: Space", "Space (spot-up + off-screen)"), ("Off-ball: Partner", "Partner (roll/pop + handoff)"),
        ("Off-ball", "All off-ball")]
TOTAL = "Total rPC/75 (floor raising adj.)"
TOP = 12


def load(before: str | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    if before:
        old = pd.read_csv(before)
    else:
        raw = subprocess.run(["git", "show", f"HEAD:{MASTER}"], cwd=REPO_ROOT, capture_output=True, check=True).stdout
        old = pd.read_csv(io.BytesIO(raw))
    new = pd.read_csv(os.path.join(REPO_ROOT, MASTER))
    return old, new


def main() -> int:
    ap = argparse.ArgumentParser(description="Before/after report for the volume credit pipeline change.")
    ap.add_argument("--before", default=None, help="Path to the earlier master CSV (default: git HEAD)")
    args = ap.parse_args()
    old, new = load(args.before)
    key = ["Player", "Year"]
    cols = [TOTAL, "Possessions", "Games", "Tm"] + [f"{c} rPC/g" for c, _ in CATS] + [f"{c} rPC/75" for c, _ in CATS] \
        + [f"{c} Plays/g" for c, _ in CATS]
    m = new[key + cols].merge(old[key + [TOTAL] + [f"{c} rPC/g" for c, _ in CATS] + [f"{c} rPC/75" for c, _ in CATS]],
                              on=key, how="left", suffixes=("", "_old"))
    q = m[m["Possessions"] >= POSS_MIN].copy()
    latest = sorted(m["Year"].unique())[-1]

    L = []
    a = L.append
    a("# Volume credit — before and after")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_before_after.py`  ")
    a(f"**Compared:** the shipped master CSV (before) and the rebuilt one (after), 2013-14 to {latest}, regular season. "
      f"Qualified = Poss ≥ {POSS_MIN}. {latest} is in progress.")
    a("")
    a("Off-ball play types, putbacks and transition now use the volume credit in "
      "`docs/calculation_spec.md` (Phases 1 and 4). On-ball numbers and floor raising are unchanged.")
    a("")

    # 1. League totals
    a("## 1. League totals, per 100 team possessions")
    a("")
    a("Change in each category's total PC across all players, divided by team possessions (season possessions ÷ 5).")
    a("")
    a("| Season | " + " | ".join(lab for _, lab in CATS) + " | Total |")
    a("|---|" + "---|" * (len(CATS) + 1))
    for yr, g in m.groupby("Year"):
        tp = g["Possessions"].sum() / 5
        cells = []
        for c, _ in CATS:
            d = (g[f"{c} rPC/g"].fillna(0) - g[f"{c} rPC/g_old"].fillna(0)) * g["Games"]
            cells.append(f"{100 * d.sum() / tp:+.2f}")
        dt = (g[TOTAL].fillna(0) - g[f"{TOTAL}_old"].fillna(0)) * g["Possessions"] / 75
        cells.append(f"{100 * dt.sum() / tp:+.2f}")
        a(f"| {yr} | " + " | ".join(cells) + " |")
    a("")
    a("Space and partner are close to zero by design: the volume part adds to zero for each play type. Crash and "
      "transition drop because putbacks and transition are now judged against their own league average.")
    a("")

    # 2. Size of the change
    q["d_total"] = q[TOTAL] - q[f"{TOTAL}_old"]
    d = q["d_total"].abs()
    a("## 2. Size of the change, qualified players, Total rPC/75")
    a("")
    a(f"Mean |change| {d.mean():.2f}, 90th percentile {d.quantile(.9):.2f}, largest {d.max():.2f}. "
      f"{100 * (d >= 0.5).mean():.0f}% of qualified player-seasons move by 0.5 or more. "
      f"For scale, the spread (SD) of Total rPC/75 among qualified players is {q[TOTAL].std():.2f}.")
    a("")
    q["rank_old"] = q.groupby("Year")[f"{TOTAL}_old"].rank(ascending=False, method="min")
    q["rank_new"] = q.groupby("Year")[TOTAL].rank(ascending=False, method="min")
    top = q[q["rank_old"] <= 50]
    moved = (top["rank_old"] - top["rank_new"]).abs()
    a(f"Of each season's top 50 by Total rPC/75, an average of {(moved > 5).groupby(top['Year']).sum().mean():.1f} "
      f"move more than 5 places and {(top['rank_new'] > 50).groupby(top['Year']).sum().mean():.1f} leave the top 50.")
    a("")

    def movers(df, col, title, n=TOP):
        df = df.dropna(subset=[col, f"{col}_old"]).copy()
        df["chg"] = df[col] - df[f"{col}_old"]
        a(f"**{title}**")
        a("")
        a("| Player | Season | Team | Before | After | Change |")
        a("|---|---|---|---|---|---|")
        for _, r in pd.concat([df.nsmallest(n, "chg"), df.nlargest(n, "chg")]).iterrows():
            a(f"| {r.Player} | {r.Year} | {r.Tm} | {r[f'{col}_old']:+.2f} | {r[col]:+.2f} | {r.chg:+.2f} |")
        a("")

    a("## 3. Biggest movers, Total rPC/75 (qualified)")
    a("")
    movers(q, TOTAL, "All seasons: biggest drops, then biggest gains")
    movers(q[q["Year"] == sorted(q["Year"].unique())[-2]], TOTAL,
           f"{sorted(q['Year'].unique())[-2]}: biggest drops, then biggest gains", n=10)

    a("## 4. Biggest movers by category, rPC/g (qualified, all seasons)")
    a("")
    for c, lab in CATS[:4]:
        movers(q, f"{c} rPC/g", f"{lab}: biggest drops, then biggest gains", n=10)

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
