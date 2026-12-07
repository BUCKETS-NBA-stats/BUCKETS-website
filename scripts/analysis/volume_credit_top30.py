"""
scripts/analysis/volume_credit_top30.py

Top 30 per off-ball group (space, partner, crash, all off-ball) and transition, current method vs
the new formula from step 5 of docs/2026-12-03_baseline_refinement_plan.md:

    PC_k = n_k (p_k - b_k),   b_k = avg_k - s_k (avg_k - HC) (n_k - E_k) / n_k

summed over the group's play types. Ranked by PC per game, qualified players (Poss >= 600).

Output: docs/volume_credit_top30.md
Analysis only. Does NOT modify build_season.py.
"""

import argparse
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.analysis.baseline_bounds_test as bb
import scripts.analysis.credit_curve_data as cd
import scripts.analysis.volume_credit_options as sh

KEYS = bb.KEYS
GROUPS = {**cd.GROUPS, "offball": [k for k in KEYS if k != "transition"], "transition": ["transition"]}
GLABEL = {**cd.GROUP_LABELS, "offball": "All off-ball (space + partner + crash)", "transition": "Transition"}
ORDER = ["offball", "space", "partner", "crash", "transition"]
TOP = 30
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_top30.md")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    ap.add_argument("--season", default="2024-25")
    args = ap.parse_args()

    s, _, _ = sh.load_shares()
    prep = bb.prepare(verbose=False)
    g, _ = sh.build_grid(prep)
    g = g[g["season"] == args.season].copy()
    n, avg = g["plays"], g["own_avg"]
    g["pc_old"] = g["pc_now"].fillna(0.0)
    pts = (g["pc_now"] + n * g["b_current"]).fillna(0.0)            # n * p, turnover-adjusted
    g["pc_new"] = (pts - n * avg) + g["key"].map(s) * (avg - g["HC"]) * (n - g["anc_P"])

    P = pd.read_parquet(os.path.join(cd.CACHE_DIR, "volume_credit_players.parquet"))
    P = P[(P["season"] == args.season) & (P["poss"] >= bb.POSS_MIN)][["PLAYER_ID", "Player", "Tm", "gp", "poss"]]

    L = []
    a = L.append
    a(f"# Top {TOP} by off-ball group and transition — current vs new")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_top30.py`  ")
    a(f"**Season:** {args.season}, regular season, qualified players (Poss ≥ {bb.POSS_MIN}), {len(P)} players.")
    a("")
    a("PC per game. **Current** = today's pipeline. **New** = the formula in step 5 of "
      "`docs/2026-12-03_baseline_refinement_plan.md`, applied per play type and added up over the group: "
      "PC = n·(p − b), b = avg − s·(avg − HC)·(n − E)/n, E = expected plays for his position. "
      "Space = spot-up + off-screen, partner = roll/pop + handoff, crash = cut + putbacks; "
      "all off-ball = the three together. Transition is separate.")
    a("")
    a("Shares: " + ", ".join(f"{cd.LABELS[k]} {s[k]:.2f}" for k in KEYS) + ".")
    a("")
    a("Each table is ranked by the new method. \"Rank now\" is the player's rank under the current method. "
      "Players in the current top 30 who fall out are listed under each table.")
    a("")

    for gname in ORDER:
        m = g[g["key"].isin(GROUPS[gname])].groupby("PLAYER_ID")
        t = pd.DataFrame({"old": m["pc_old"].sum(), "new": m["pc_new"].sum(), "plays": m["plays"].sum(),
                          "exp": m["anc_P"].sum()}).reset_index()
        t = P.merge(t, on="PLAYER_ID", how="inner")
        for c in ("old", "new", "plays", "exp"):
            t[c + "_g"] = t[c] / t["gp"]
        t["rank_old"] = t["old_g"].rank(ascending=False, method="min").astype(int)
        t["rank_new"] = t["new_g"].rank(ascending=False, method="min").astype(int)
        top = t.sort_values("new_g", ascending=False).head(TOP)

        a(f"## {GLABEL[gname]}")
        a("")
        a("| Rank | Player | Team | Plays/g | Expected/g | rPC/g now | rPC/g new | Change | Rank now |")
        a("|---|---|---|---|---|---|---|---|---|")
        for _, r in top.iterrows():
            a(f"| {r.rank_new} | {r.Player} | {r.Tm} | {r.plays_g:.1f} | {r.exp_g:.1f} | {r.old_g:+.2f} | "
              f"{r.new_g:+.2f} | {r.new_g - r.old_g:+.2f} | {r.rank_old} |")
        out = t[(t["rank_old"] <= TOP) & (t["rank_new"] > TOP)].sort_values("rank_old")
        a("")
        if len(out):
            a("**Out of the top 30:** " + "; ".join(
                f"{r.Player} ({r.rank_old} → {r.rank_new}, {r.old_g:+.2f} → {r.new_g:+.2f})"
                for _, r in out.iterrows()))
        else:
            a("**Out of the top 30:** none.")
        a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
