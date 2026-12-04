"""
scripts/analysis/volume_credit_groups.py

Consolidates the new per-play-type baseline formula (step 5 decision in
docs/2026-12-03_baseline_refinement_plan.md) into build_season.py's off-ball groups and reports the
implied combined baseline. Pricing stays per play type:

    PC_k = n_k (p_k - b_k),   b_k = avg_k - u_k (n_k - A_k) / n_k,   u_k = s_k (avg_k - HC)

Each group G (space, partner, crash, all off-ball, transition) adds up its members:

    N_G = sum n_k,  p_G = sum n_k p_k / N_G,  PC_G = sum PC_k = N_G (p_G - b_G)

    b_G = sum n_k b_k / N_G = avg_G - sum_k c_k (n_k - E_k) / N_G,   avg_G = sum n_k avg_k / N_G

avg_G is the league average for the plays he ran, so b_G is "what his plays are worth on
average, minus his volume credits spread over his group plays". It stays defined when a member has
zero plays, as long as the group has some.

Output: docs/volume_credit_groups.md
Analysis only. Does NOT modify build_season.py.
"""

import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.analysis.baseline_bounds_test as bb
import scripts.analysis.credit_curve_data as cd
import scripts.analysis.volume_credit_options as sh

KEYS = bb.KEYS
LABEL = cd.LABELS
GROUPS = {**cd.GROUPS, "offball": [k for k in KEYS if k != "transition"], "transition": ["transition"]}
GLABEL = {**cd.GROUP_LABELS, "offball": "All off-ball (space + partner + crash)", "transition": "Transition (separate from off-ball)"}
SEASON = "2024-25"
BAD_SEASON = None   # no season left out: missing rows that are probably NBA.com gaps are treated as unknown
EXAMPLES = ["Stephen Curry", "Klay Thompson", "Karl-Anthony Towns", "Brook Lopez", "Nikola Jokić",
            "Jarrett Allen", "Steven Adams", "Giannis Antetokounmpo", "Amen Thompson", "Josh Hart"]
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_groups.md")
BANDS = [(0, 0.5, "under ½"), (0.5, 0.75, "½–¾"), (0.75, 1.25, "¾–1¼"), (1.25, 2, "1¼–2"), (2, np.inf, "over 2")]


def main() -> int:
    s, _, _ = sh.load_shares()
    prep = bb.prepare(verbose=False)
    g, _ = sh.build_grid(prep)
    n, avg, hc = g["plays"], g["own_avg"], g["HC"]
    g["u"] = g["key"].map(s) * (avg - hc)
    g["pts"] = (g["pc_now"] + n * g["b_current"]).fillna(0.0)          # n * p, turnover-adjusted
    g["pc_new"] = (g["pts"] - n * avg) + g["u"] * (n - g["anc_P"])
    g["pc_now"] = g["pc_now"].fillna(0.0)
    g["nb_new"] = g["pts"] - g["pc_new"]                                 # n * b_k (defined at n = 0)
    g["nb_now"] = g["pts"] - g["pc_now"]
    g["navg"] = n * avg
    g["vol"] = g["u"] * (n - g["anc_P"])

    rows = []
    for gname, ms in GROUPS.items():
        x = g[g["key"].isin(ms)].groupby(["season", "PLAYER_ID"])[
            ["plays", "anc_P", "pts", "pc_new", "pc_now", "nb_new", "nb_now", "navg", "vol"]].sum()
        x["grp"] = gname
        rows.append(x.reset_index())
    G = pd.concat(rows, ignore_index=True)
    N = G["plays"].where(G["plays"] > 0)
    G["p"] = G["pts"] / N
    G["b_new"] = G["nb_new"] / N
    G["b_now"] = G["nb_now"] / N
    G["mix"] = G["navg"] / N
    G["ratio"] = G["plays"] / G["anc_P"]
    pos = prep["pos"][["season", "PLAYER_ID", "poss"]]
    names = prep["out"][["season", "PLAYER_ID", "Player", "Games"]]
    G = G.merge(pos, on=["season", "PLAYER_ID"], how="left").merge(names, on=["season", "PLAYER_ID"], how="left")
    Gq = G[(G["poss"] >= bb.POSS_MIN) & (G["season"] != BAD_SEASON)]

    L = []; a = L.append
    a("# Off-ball groups — implied combined baselines")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_groups.py`")
    a("")
    a("Each play type keeps its own baseline (`docs/volume_credit_examples.md`). Each group adds up its "
      "members and reports the baseline that the total implies:")
    a("")
    a("    PC_G = N_G · (p_G − b_G)")
    a("    N_G  = Σ n_k            p_G = Σ n_k·p_k / N_G")
    a("    b_G  = Σ n_k·b_k / N_G  = avg_G − Σ c_k·(n_k − E_k) / N_G")
    a("")
    a("- **avg_G** = Σ n_k·avg_k / N_G: the league average for the plays he ran (his play types, weighted by how many of each).")
    a("- **c_k** = s_k·(avg_k − HC): the play type's credit per extra play; **E_k** his expected plays of that type for his position.")
    a("- So the group baseline is his play-type average minus his total volume credit spread over his group "
      "plays. It is defined even when a member has zero plays.")
    a("")
    a("Groups as in `build_season.py`: space = spot-up + off-screen, partner = roll/pop + handoff, crash = cut + "
      "putbacks; all off-ball = space + partner + crash. Transition is separate, not part of off-ball. "
      "Population tables: qualified (Poss ≥ 600), all seasons. A missing play-type row counts as zero plays, "
      "except when expected plays are 20 or more and his unrecorded possessions could hold them (then unknown, no deduction).")
    a("")

    # 1. Population
    a("## 1. Implied group baseline across players")
    a("")
    a("Median b_G and median (b_G − avg_G) by group volume relative to his expected group volume (sum of the members' expected plays).")
    a("")
    a("| Group | " + " | ".join(f"{b[2]}: b / b − avg_G" for b in BANDS) + " | 99th pct b | Max b |")
    a("|---|" + "---|" * (len(BANDS) + 2))
    for gname in GROUPS:
        r = Gq[(Gq["grp"] == gname) & (Gq["plays"] >= 10)]
        cells = []
        for lo, hi, _ in BANDS:
            m = r[(r["ratio"] >= lo) & (r["ratio"] < hi)]
            cells.append(f"{m['b_new'].median():.2f} / {(m['b_new'] - m['mix']).median():+.2f} (n={len(m)})")
        a(f"| {GLABEL[gname]} | " + " | ".join(cells) + f" | {r['b_new'].quantile(.99):.2f} | {r['b_new'].max():.2f} |")
    a("")
    a("**Share of qualified player-seasons below half their expected group volume** (zero plays included), against the "
      "share of member play-type rows below half their own expected volume:")
    a("")
    a("| Group | Group under ½ | Member rows under ½ | Group with < 10 plays |")
    a("|---|---|---|---|")
    gall = g.merge(pos, on=["season", "PLAYER_ID"], how="left", suffixes=("", "_p"))
    gall = gall[(gall["poss"] >= bb.POSS_MIN) & (gall["season"] != BAD_SEASON)]
    for gname, ms in GROUPS.items():
        r = G[(G["grp"] == gname) & (G["poss"] >= bb.POSS_MIN) & (G["season"] != BAD_SEASON)]
        mr = gall[gall["key"].isin(ms)]
        a(f"| {GLABEL[gname]} | {100 * (r['ratio'] < 0.5).mean():.0f}% | "
          f"{100 * (mr['plays'] / mr['anc_P'] < 0.5).mean():.0f}% | {100 * (r['plays'] < 10).mean():.0f}% |")
    a("")

    # 2. Examples
    a(f"## 2. Examples, {SEASON}")
    a("")
    E = G[(G["season"] == SEASON) & G["Player"].isin(EXAMPLES)]
    for gname, ms in GROUPS.items():
        e = E[E["grp"] == gname].set_index("Player").reindex(EXAMPLES).dropna(subset=["season"])
        a(f"### {GLABEL[gname]}")
        a("")
        a("| Player | N | E | p | avg_G | Baseline today → new | PC today → new |")
        a("|---|---|---|---|---|---|---|")
        for pl, r in e.iterrows():
            if r["plays"] <= 0:
                a(f"| {pl} | 0 | {r['anc_P']:.0f} | — | — | — | {r['pc_now']:+.1f} → **{r['pc_new']:+.1f}** |")
                continue
            a(f"| {pl} | {r['plays']:.0f} | {r['anc_P']:.0f} | {r['p']:.3f} | {r['mix']:.3f} | "
              f"{r['b_now']:.3f} → **{r['b_new']:.3f}** | {r['pc_now']:+.1f} → **{r['pc_new']:+.1f}** |")
        a("")
        # Step through two players: one well above, one well below expected group volume
        if len(ms) > 1 and len(e):
            ee = e[e["plays"] > 0]
            for pl in (ee["ratio"].idxmax(), ee["ratio"].idxmin()):
                r = ee.loc[pl]
                pid = int(r["PLAYER_ID"])
                mem = g[(g["season"] == SEASON) & (g["PLAYER_ID"] == pid) & g["key"].isin(ms)].set_index("key")
                avgs = " + ".join(f"{mem.at[k, 'plays']:.0f}×{mem.at[k, 'own_avg']:.3f}" for k in ms)
                vols = " + ".join(f"{mem.at[k, 'u']:.3f}×({mem.at[k, 'plays']:.0f} − {mem.at[k, 'anc_P']:.0f})" for k in ms)
                a(f"- **{pl}**: N = {r['plays']:.0f}. avg_G = ({avgs}) / {r['plays']:.0f} = {r['mix']:.3f}. "
                  f"Volume credit = {vols} = {r['vol']:+.1f}. "
                  f"b = {r['mix']:.3f} − ({r['vol']:+.1f}) / {r['plays']:.0f} = {r['b_new']:.3f}. "
                  f"PC = {r['plays']:.0f} × ({r['p']:.3f} − {r['b_new']:.3f}) = {r['pc_new']:+.1f} "
                  f"({r['pc_new'] / max(r['Games'], 1):+.2f}/g).")
            a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + chr(10))
    os.replace(tmp, RESULTS_DOC)
    err = float((G["pc_new"] - G["plays"].where(G["plays"] > 0) * (G["p"] - G["b_new"])).abs().max())
    print(f"[{'OK' if err < 1e-6 else 'WARN'}]   Max |PC_G − N_G (p_G − b_G)|: {err:.2e}")
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
