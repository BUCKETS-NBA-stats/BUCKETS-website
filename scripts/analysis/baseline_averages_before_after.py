"""
scripts/analysis/baseline_averages_before_after.py

Before/after report for step 8 of docs/2026-12-03_baseline_refinement_plan.md (baseline averages
and turnover rates): the shipped master CSV (git HEAD by default) against the rebuilt one in the
working tree, plus the season averages the new baselines use.

Output: docs/baseline_averages_before_after.md
"""

import argparse
import io
import json
import os
import subprocess
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

MASTER = "assets/data/league-table-combined.csv"
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "baseline_averages_before_after.md")
POSS_MIN = 600
CATS = ["On-ball", "Off-ball: Space", "Off-ball: Partner", "Off-ball: Crash", "Transition"]
TOTAL = "Total rPC/75 (floor raising adj.)"
TOTAL_G = "Total rPC/g (ex. floor raising)"
SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20", "2020-21",
           "2021-22", "2022-23", "2023-24", "2024-25", "2025-26", "2026-27"]
REPORT_YEARS = ["2024-25", "2025-26"]
TOP = 12


def load(before: str | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    if before:
        old = pd.read_csv(before)
    else:
        raw = subprocess.run(["git", "show", f"HEAD:{MASTER}"], cwd=REPO_ROOT, capture_output=True, check=True).stdout
        old = pd.read_csv(io.BytesIO(raw))
    new = pd.read_csv(os.path.join(REPO_ROOT, MASTER))
    return old, new


def season_averages(season: str) -> dict:
    """On-ball and transition averages for one season, from the phase functions."""
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    df = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    with open(os.path.join(raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as f:
        cfg["PCT_AST_PTS_IN_PA"] = json.load(f)["values"]["PCT_AST_PTS_IN_PA"]
    df = bs.compute_scoring_share_of_tov(df)
    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr = bs.phase2_transition(df, cfg)
    pt3a, _ = bs.phase3a_passing(df, pt1a, pt2, cfg)
    pt3b = bs.phase3b_passing(pt3a, tr["TR_PPP_RATIO"], cfg)
    ob = bs.onball_averages(pt1a, pt3b, cfg)
    pm = pt3b.set_index("PLAYER_ID")[["est_tr_pm_pts", "est_tr_pm_plays_final"]]
    t = pt2.set_index("PLAYER_ID").join(pm, how="left").fillna(0.0)
    plays = t["scoring_plays"].sum() + t["est_tr_pm_plays_final"].sum()
    tr_avg = (t["pts"].sum() + t["est_tr_pm_pts"].sum()) / plays
    tr_rate = t["tov_total"].sum() / plays
    pen = cfg["CTG_TOV_PENALTY"]
    return {"season": season, "ctg_hc": cfg["CTG_HC_PPP"], **ob,
            "tr_avg": tr_avg, "tr_rate": tr_rate, "tr_net": tr_avg + pen * tr_rate,
            "tr_old": tr["TR_AVG_PPP"], "tr_old_rate": tr["TR_OVERALL_TOV_RATE"]}


def main() -> int:
    ap = argparse.ArgumentParser(description="Before/after report for the baseline averages and turnover rates change.")
    ap.add_argument("--before", default=None, help="Path to the earlier master CSV (default: git HEAD)")
    args = ap.parse_args()
    old, new = load(args.before)
    key = ["Player", "Year"]
    pc75 = [f"{c} rPC/75" for c in CATS] + ["On-ball Scoring rPC/75", "On-ball Playmaking rPC/75"]
    cols = [TOTAL, TOTAL_G, "Possessions", "Games", "Tm", "On-ball Plays/75"] + [f"{c} rPC/g" for c in CATS] + pc75
    m = new[key + cols].merge(old[key + [TOTAL, TOTAL_G] + [f"{c} rPC/g" for c in CATS] + pc75],
                              on=key, how="left", suffixes=("", "_old"))

    print("[INFO] Computing season averages...")
    avgs = pd.DataFrame([season_averages(s) for s in SEASONS])

    L = []
    a = L.append
    a("# Baseline averages and turnover rates — before and after")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/baseline_averages_before_after.py`  ")
    a("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 8")
    a("")
    a("## What changed")
    a("")
    a("- **On-ball.** Every on-ball scoring and passing play is judged against one league average across all "
      "on-ball plays, points and turnovers alike. Before: each on-ball scoring play type against the higher of "
      "its own average and the Cleaning the Glass half-court average, passing against the half-court average, and "
      "turnovers against an 8.9% rate that left out miscellaneous plays.")
    a("- **Off-ball and putbacks.** Expected turnovers at each play type's own rate per scoring play, instead of the "
      "on-ball rate applied to all possessions.")
    a("- **Transition.** Average and turnover rate over scoring plus passing plays, instead of per possession with "
      "bad passes left in as scoring possessions.")
    a("- **Volume credit.** Extra and missing off-ball, putback and transition plays due to the player are valued "
      "against the on-ball average, after the turnover penalty on both sides. Before: against the half-court "
      "average, before turnovers.")
    a("")
    a("## Season averages")
    a("")
    a("Points per play, turnover rate per play, and net value after the turnover penalty. Transition before is per "
      "possession, as the old baseline used it.")
    a("")
    a("| Season | On-ball points | On-ball TOV rate | On-ball net | CTG half court | Transition points | Transition TOV rate | Transition net | Transition before (points, TOV rate) |")
    a("|---|---|---|---|---|---|---|---|---|")
    for _, r in avgs.iterrows():
        a(f"| {r['season']} | {r['OB_AVG_PPP']:.3f} | {r['OB_TOV_RATE']:.1%} | {r['OB_NET_PPP']:.3f} | {r['ctg_hc']:.3f} "
          f"| {r['tr_avg']:.3f} | {r['tr_rate']:.1%} | {r['tr_net']:.3f} | {r['tr_old']:.3f}, {r['tr_old_rate']:.1%} |")
    a("")

    a("## League totals by category")
    a("")
    a("Points per team game (sum of PC over all players ÷ team games). After the change each category nets to "
      "zero; on-ball keeps a small remainder from passing padding and players with passing but no on-ball scoring "
      "row. Floor raising PC is unchanged and not included.")
    a("")
    a("| Season | " + " | ".join(f"{c} before | after" for c in CATS) + " | Total before | after |")
    a("|---|" + "---|---|" * (len(CATS) + 1))
    for y in sorted(m["Year"].unique()):
        s = m[m["Year"] == y]
        tg = 30 * s["Games"].max()
        row = [y]
        for c in CATS + [None]:
            col = f"{c} rPC/g" if c else TOTAL_G
            row.append(f"{(s[col + '_old'] * s['Games']).sum() / tg:+.2f}")
            row.append(f"{(s[col] * s['Games']).sum() / tg:+.2f}")
        a("| " + " | ".join(row) + " |")
    a("")

    for y in REPORT_YEARS:
        q = m[(m["Year"] == y) & (m["Possessions"] >= POSS_MIN)].copy()
        q["d"] = q[TOTAL] - q[TOTAL + "_old"]
        for c in CATS:
            q[f"d_{c}"] = q[f"{c} rPC/75"].fillna(0.0) - q[f"{c} rPC/75_old"].fillna(0.0)
        rho = q[TOTAL].rank().corr(q[TOTAL + "_old"].rank())
        a(f"## {y}, qualified players (Poss ≥ {POSS_MIN})")
        a("")
        a(f"`{TOTAL}`, {len(q)} players. Mean change {q['d'].mean():+.2f}, SD of change {q['d'].std():.2f}, "
          f"largest gain {q['d'].max():+.2f}, largest loss {q['d'].min():+.2f}. Rank correlation before/after {rho:.3f}.")
        a("")
        a("Average change by on-ball volume (On-ball Plays/75):")
        a("")
        a("| On-ball plays per 75 | Players | Mean change | On-ball | Off-ball | Transition |")
        a("|---|---|---|---|---|---|")
        bins = [0, 5, 10, 15, 20, 25, 100]
        q["bin"] = pd.cut(q["On-ball Plays/75"].fillna(0.0), bins, right=False)
        for b, g in q.groupby("bin", observed=True):
            offb = g[[f"d_{c}" for c in CATS if c.startswith("Off-ball")]].sum(axis=1)
            a(f"| {int(b.left)}–{int(b.right) if b.right < 100 else '+'} | {len(g)} | {g['d'].mean():+.2f} "
              f"| {g['d_On-ball'].mean():+.2f} | {offb.mean():+.2f} | {g['d_Transition'].mean():+.2f} |")
        a("")

        def movers(df, title):
            a(f"**{title}**")
            a("")
            a("| Player | Tm | Before | After | Change | On-ball | Space | Partner | Crash | Transition |")
            a("|---|---|---|---|---|---|---|---|---|---|")
            for _, r in df.iterrows():
                a(f"| {r['Player']} | {r['Tm']} | {r[TOTAL + '_old']:+.2f} | {r[TOTAL]:+.2f} | {r['d']:+.2f} | "
                  + " | ".join(f"{r[f'd_{c}']:+.2f}" for c in CATS) + " |")
            a("")

        movers(q.nsmallest(TOP, "d"), "Largest losses")
        movers(q.nlargest(TOP, "d"), "Largest gains" if q["d"].max() > 0 else "Smallest losses")

        top_new = q.nlargest(20, TOTAL).copy()
        top_new["rank_old"] = q[TOTAL + "_old"].rank(ascending=False).reindex(top_new.index).astype(int)
        a("**Top 20 after the change**")
        a("")
        a("| Rank | Player | Tm | After | Before | Rank before |")
        a("|---|---|---|---|---|---|")
        for i, (_, r) in enumerate(top_new.iterrows(), 1):
            a(f"| {i} | {r['Player']} | {r['Tm']} | {r[TOTAL]:+.2f} | {r[TOTAL + '_old']:+.2f} | {r['rank_old']} |")
        a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(L))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK] Wrote {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
