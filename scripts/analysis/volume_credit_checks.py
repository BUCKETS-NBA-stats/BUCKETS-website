"""
scripts/analysis/volume_credit_checks.py

Two checks on the new baseline formula (step 5 decision in
docs/2026-12-03_baseline_refinement_plan.md):

    PC = n (p - b),   b = avg - s (avg - HC) (n - E) / n,   E = expected plays for his position

1. Low volume. Below expected volume the per-play baseline b climbs above the play-type average, without
   limit as n -> 0. Checks whether the resulting PC is sensible: how high b gets, whether anyone at low
   volume can beat it, how big the volume deduction is per player, and whether it persists year to year
   (a role) or bounces around (noise).

2. Off-ball groups (build_season.py's space / partner / crash; transition on its own). Volume is
   compared with expected and credited per group, with the share s_G fitted on group volume (credit_curve_fit.py,
   keys space / partner / crash) and the group's league average:

       PC_G = sum_k n_k (p_k - avg_k)  +  s_G (avg_G - HC) (N_G - A_G)

   N_G = the group's plays, A_G = the sum of its members' expected plays. In baseline form every play
   of type k in the group has b_k = avg_k - s_G (avg_G - HC) (N_G - A_G) / N_G.

Excludes nothing by season, but 2023-24 has many missing play-type rows (see the plan doc); the
low-volume tables show it with and without that season.

Output: docs/volume_credit_checks.md
Analysis only. Does NOT modify build_season.py.
"""

import os
import pickle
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
GROUP_OF = {m: gname for gname, ms in cd.GROUPS.items() for m in ms}
GROUP_OF["transition"] = "transition"
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_checks.md")
BAD_SEASON = None   # no season left out: missing rows that are probably NBA.com gaps are treated as unknown
BANDS = [(0, 0.25, "under ¼"), (0.25, 0.5, "¼–½"), (0.5, 0.75, "½–¾"), (0.75, 1.25, "¾–1¼"),
         (1.25, 2, "1¼–2"), (2, np.inf, "over 2")]


def group_shares():
    out = {}
    for gname in cd.GROUPS:
        with open(os.path.join(cd.CACHE_DIR, f"fit_results_{gname}.pkl"), "rb") as f:
            r = pickle.load(f)
        boot = [b[1] for b in r["m2_boot"]]
        out[gname] = {"s": float(r["m2"]["flat_s"]), "lo": float(np.percentile(boot, 5)),
                      "hi": float(np.percentile(boot, 95)),
                      "cov": float(r["cov"][2.0]["share_between_adj"]), "cov_in": float(r["cov"][2.0]["share_insea"]),
                      "disp": float(r["cov"][2.0]["share_dispersion"]), "m3": float(np.mean(r["m3"]["s"][:2])),
                      "aic": float(r["m2"]["aic_gain_curve"])}
    return out


def yoy(Pf: pd.DataFrame, col: str, Q: pd.DataFrame):
    nxt = {x: cd.SEASONS[i + 1] for i, x in enumerate(cd.SEASONS[:-1])}
    Qn = Q.assign(ns=Q["season"].map(nxt)).dropna(subset=["ns"])
    pr = Qn.merge(Q, left_on=["ns", "PLAYER_ID"], right_on=["season", "PLAYER_ID"], suffixes=("", "_n"))
    pr["moved"] = pr["Tm"] != pr["Tm_n"]
    mv, st = pr[pr["moved"]], pr[~pr["moved"]]
    return mv[col].corr(mv[f"{col}_n"]), st[col].corr(st[f"{col}_n"]), int(len(mv)), int(len(st))


def main() -> int:
    s, _, _ = sh.load_shares()
    sg = group_shares()
    print("[INFO] Group shares: " + ", ".join(f"{k} {v['s']:.2f}" for k, v in sg.items()))
    prep = bb.prepare(verbose=False)
    g, _ = sh.build_grid(prep)

    n, avg, hc = g["plays"], g["own_avg"], g["HC"]
    g["s"] = g["key"].map(s)
    g["gap"] = avg - hc
    g["unit"] = g["s"] * g["gap"]
    g["p"] = np.where(n > 0, g["pc_now"] / n.where(n > 0, 1) + g["b_current"], np.nan)
    g["eff"] = (n * (g["p"] - avg)).fillna(0.0)
    g["vol"] = g["unit"] * (n - g["anc_P"])
    g["b_new"] = avg - g["unit"] * (n - g["anc_P"]) / n.where(n > 0)
    g["ratio"] = n / g["anc_P"]
    eff_shift = ((g["b_current"] - avg) * n).fillna(0.0)
    g["d_A"] = 0.0
    g["d_ZP"] = eff_shift + g["vol"]
    g["d_EFF"] = eff_shift                      # efficiency term only (= variant B)
    g["d_VOL"] = g["vol"]                       # volume term only, for its own YoY check

    # Grouped
    g["grp"] = g["key"].map(GROUP_OF)
    gk = ["season", "PLAYER_ID", "grp"]
    g["N_G"] = g.groupby(gk)["plays"].transform("sum")
    g["A_G"] = g.groupby(gk)["anc_P"].transform("sum")
    lg = g.assign(pts=g["plays"] * avg).groupby(["season", "grp"])[["pts", "plays"]].sum()
    g["avg_G"] = pd.Series(list(zip(g["season"], g["grp"]))).map((lg["pts"] / lg["plays"]).to_dict()).to_numpy()
    g["s_G"] = g["grp"].map({**{k: v["s"] for k, v in sg.items()}, "transition": s["transition"]})
    g["unit_G"] = g["s_G"] * (g["avg_G"] - hc)
    w = (g["anc_P"] / g["A_G"].where(g["A_G"] > 0)).fillna(0.0)   # allocate the group term to members
    g["vol_G"] = g["unit_G"] * (g["N_G"] - g["A_G"]) * w
    g["d_GR"] = eff_shift + g["vol_G"]
    g["b_G"] = avg - g["unit_G"] * (g["N_G"] - g["A_G"]) / g["N_G"].where(g["N_G"] > 0)
    g["ratio_G"] = g["N_G"] / g["A_G"]

    prep2 = dict(prep)
    prep2["long"] = g.drop(columns=[c for c in g.columns if c.startswith("b_") and c not in ("b_current",)])
    P, Q, rate_g, rate_75 = bb.assemble(prep2, ["A", "ZP", "GR", "EFF", "VOL"])
    gq = g.merge(P[["season", "PLAYER_ID", "Player", "gp"]], on=["season", "PLAYER_ID"], how="left")
    gq = gq[gq["poss"] >= bb.POSS_MIN]
    good = gq[gq["season"] != BAD_SEASON]

    L = []; a = L.append
    a("# Sense checks — low-volume baselines and off-ball groups")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_checks.py`  ")
    a("**Formula:** PC = n·(p − b), b = avg − s·(avg − HC)·(n − E)/n, E = expected plays for his position "
      "(`docs/volume_credit_examples.md`). Qualified = Poss ≥ 600. "
      "All seasons. A missing play-type row counts as zero plays, except when the player's expected plays are 20 or more "
      "and his unrecorded possessions could hold them: then it's probably a gap in NBA.com's data and is "
      "treated as unknown (no deduction).")
    a("")

    # ── 1. Low volume ────────────────────────────────────────────────────────
    a("## 1. Low volume")
    a("")
    a("### 1a. How high does the baseline get?")
    a("")
    a("Real rows only (n ≥ 10). \"Beat it\" = the player's points per play is above his baseline, i.e. "
      "positive PC for that play type.")
    a("")
    a("| Play type | Credit per extra play | Rows under ½ of expected | Median b there | 95th pct b | Max b | Beat it (under ½) | Beat it (¾–1¼) |")
    a("|---|---|---|---|---|---|---|---|")
    real = good[good["plays"] >= 10]
    for k in KEYS:
        r = real[real["key"] == k]
        lo = r[r["ratio"] < 0.5]
        mid = r[(r["ratio"] >= 0.75) & (r["ratio"] < 1.25)]
        a(f"| {LABEL[k]} | {r['unit'].mean():.3f} | {100 * len(lo) / max(len(r), 1):.0f}% | "
          f"{lo['b_new'].median():.2f} | {lo['b_new'].quantile(.95):.2f} | {lo['b_new'].max():.2f} | "
          f"{100 * (lo['p'] > lo['b_new']).mean():.0f}% | {100 * (mid['p'] > mid['b_new']).mean():.0f}% |")
    a("")
    a("### 1b. The baseline gets extreme but the deduction is limited")
    a("")
    a("Below expected volume, PC = n·(p − avg) − (credit per extra play)·(E − n). The volume deduction depends on the "
      "*missing* plays, not on n, so it can never exceed (credit per extra play) × E however few plays the player has. "
      "Volume part per qualified player-season, PC per 75 possessions:")
    a("")
    a("| Play type | 1st pct | 10th | Median | 90th | 99th | Efficiency part SD (for scale) |")
    a("|---|---|---|---|---|---|---|")
    for k in KEYS:
        r = good[good["key"] == k]
        v = r["vol"] / r["poss"] * 75
        e = r["eff"] / r["poss"] * 75
        q = v.quantile([.01, .1, .5, .9, .99])
        a(f"| {LABEL[k]} | {q[.01]:+.2f} | {q[.1]:+.2f} | {q[.5]:+.2f} | {q[.9]:+.2f} | {q[.99]:+.2f} | {e.std():.2f} |")
    a("")
    a("### 1c. Volume deduction or credit by volume band, all seven play types")
    a("")
    a("Mean volume part per play type (rPC/75) for player-seasons in each band of n/E.")
    a("")
    a("| Play type | " + " | ".join(b[2] for b in BANDS) + " |")
    a("|---|" + "---|" * len(BANDS))
    for k in KEYS:
        r = good[good["key"] == k]
        v = r["vol"] / r["poss"] * 75
        cells = [f"{v[(r['ratio'] >= lo) & (r['ratio'] < hi)].mean():+.2f}" for lo, hi, _ in BANDS]
        a(f"| {LABEL[k]} | " + " | ".join(cells) + " |")
    a("")

    # Year-over-year persistence of the two terms
    a("### 1d. Is the volume deduction a role or noise?")
    a("")
    a("Year-over-year correlation of the volume part, summed over the seven play types (rPC/75, Poss ≥ 600 both "
      "seasons). A volume part that persists like a player trait is measuring a stable role; one that bounces "
      "would be noise.")
    a("")
    a("| Part | Movers r | Stayers r |")
    a("|---|---|---|")
    Q["vol75"] = rate_75(Q["d_VOL_all"])
    mv, st, nm, ns = yoy(P, "vol75", Q)
    a(f"| Volume part (seven play types) | {mv:.3f} | {st:.3f} |")
    for k in KEYS:
        Q[f"vol75_{k}"] = rate_75(Q[f"d_VOL_{k}"])
        mv, st, _, _ = yoy(P, f"vol75_{k}", Q)
        a(f"| — {LABEL[k]} | {mv:.3f} | {st:.3f} |")
    a("")
    a(f"{nm} mover pairs, {ns} stayer pairs.")
    a("")

    a("### 1e. Biggest total volume deductions and credits (all seven play types, rPC/75)")
    a("")
    Qg = Q[Q["season"] != BAD_SEASON]
    a("| Player | Season | Pos. | Volume part | Biggest pieces |")
    a("|---|---|---|---|---|")
    for i in list(Qg["vol75"].sort_values().head(10).index) + list(Qg["vol75"].sort_values().tail(5).index[::-1]):
        rr = Qg.loc[i]
        parts = sorted(((rr[f"vol75_{k}"], k) for k in KEYS), key=lambda t: -abs(t[0]))[:3]
        pi = "—" if pd.isna(rr["position_index"]) else f"{rr['position_index']:.2f}"
        a(f"| {rr['Player']} | {rr['season']} | {pi} | {rr['vol75']:+.2f} | "
          + ", ".join(f"{LABEL[k]} {v:+.2f}" for v, k in parts) + " |")
    a("")
    a("### 1f. Lowest-volume real rows per play type (Poss ≥ 1500)")
    a("")
    a("| Play type | Player | Season | n | E | p | b | PC | of which volume |")
    a("|---|---|---|---|---|---|---|---|---|")
    for k in KEYS:
        r = real[(real["key"] == k) & (real["poss"] >= 1500)].sort_values("ratio").head(3)
        for _, rr in r.iterrows():
            a(f"| {LABEL[k]} | {rr['Player']} | {rr['season']} | {rr['plays']:.0f} | {rr['anc_P']:.0f} | "
              f"{rr['p']:.3f} | {rr['b_new']:.2f} | {rr['eff'] + rr['vol']:+.1f} | {rr['vol']:+.1f} |")
    a("")

    # ── 2. Groups ───────────────────────────────────────────────────────────
    a("## 2. Off-ball groups")
    a("")
    a("Volume compared with expected and credited per group (space = spot-up + off-screen, partner = roll/pop + handoff, "
      "crash = cut + putbacks; transition alone). Efficiency is still judged per play type against its own "
      "average. Group expected plays = sum of the members' expected plays.")
    a("")
    a("### 2a. Fitted player share on group volume")
    a("")
    a("| Group | Members' shares | Members' play-weighted average | Method 2 single share (90% range) | Cov. ratio between / in-season | Dispersion | Method 3 | Curve beats a single share? (AIC gain) |")
    a("|---|---|---|---|---|---|---|---|")
    tot = good.groupby("key")["plays"].sum()
    for gname, ms in cd.GROUPS.items():
        v = sg[gname]
        wavg = sum(s[m] * tot[m] for m in ms) / sum(tot[m] for m in ms)
        a(f"| {LABEL[gname]} | " + ", ".join(f"{LABEL[m]} {s[m]:.2f}" for m in ms) + f" | {wavg:.2f} | "
          f"{v['s']:.2f} ({v['lo']:.2f}–{v['hi']:.2f}) | {v['cov']:.2f} / {v['cov_in']:.2f} | {v['disp']:.2f} | "
          f"{v['m3']:.2f} | {v['aic']:+.1f} |")
    a("")
    a("### 2b. Credit per extra play, latest season")
    a("")
    last = cd.SEASONS[-2]
    a(f"{last}. Per type: s·(avg − HC). Per group: s_G·(avg_G − HC).")
    a("")
    a("| Group | Per type | Group |")
    a("|---|---|---|")
    gl = g[g["season"] == last]
    for gname, ms in cd.GROUPS.items():
        per = ", ".join(f"{LABEL[m]} {gl.loc[gl['key'] == m, 'unit'].iloc[0]:.3f}" for m in ms)
        a(f"| {LABEL[gname]} | {per} | {gl.loc[gl['grp'] == gname, 'unit_G'].iloc[0]:.3f} |")
    a("")
    a("### 2c. Per type vs grouped: effect on Total rPC/75 (qualified)")
    a("")
    a("| Comparison | Mean |Δ| | 90th pct |Δ| | Max |Δ| |")
    a("|---|---|---|---|")
    for v1, v2, nmz in (("A", "ZP", "Current → per type"), ("A", "GR", "Current → grouped"), ("ZP", "GR", "Per type → grouped")):
        d = (Q[f"pc75_{v2}"] - Q[f"pc75_{v1}"]).abs()
        a(f"| {nmz} | {d.mean():.2f} | {d.quantile(.9):.2f} | {d.max():.2f} |")
    a("")
    a("**Who moves most between per type and grouped** (rPC/75; the volume part, grouped minus per type):")
    a("")
    a("| Player | Season | Pos. | Per type | Grouped | Δ | Where |")
    a("|---|---|---|---|---|---|---|")
    d = Qg["pc75_GR"] - Qg["pc75_ZP"]
    for i in list(d.sort_values().head(6).index) + list(d.sort_values().tail(6).index[::-1]):
        rr = Qg.loc[i]
        parts = []
        for gname, ms in cd.GROUPS.items():
            dd = sum(float(rate_75(Qg[f"d_GR_{m}"] - Qg[f"d_ZP_{m}"])[i]) for m in ms)
            if abs(dd) >= 0.05:
                parts.append(f"{gname} {dd:+.2f}")
        pi = "—" if pd.isna(rr["position_index"]) else f"{rr['position_index']:.2f}"
        a(f"| {rr['Player']} | {rr['season']} | {pi} | {rr['pc75_ZP']:.2f} | {rr['pc75_GR']:.2f} | {d[i]:+.2f} | "
          + ", ".join(parts) + " |")
    a("")
    a("### 2d. Low volume under grouping")
    a("")
    a("All qualified player-seasons with play-type data, zero rows included. Per type counts each member "
      "play type separately; grouped counts the group once. Baselines among rows with 10+ plays.")
    a("")
    a("| Group | Per type: under ½ of expected | Grouped: under ½ of expected | Per type: 95th pct b there | Grouped: 95th pct b there |")
    a("|---|---|---|---|---|")
    for gname, ms in cd.GROUPS.items():
        r = good[good["grp"] == gname]
        rg = r.drop_duplicates(["season", "PLAYER_ID"])
        r10 = r[r["plays"] >= 10]
        a(f"| {LABEL[gname]} | {100 * (r['ratio'] < 0.5).mean():.0f}% | {100 * (rg['ratio_G'] < 0.5).mean():.0f}% | "
          f"{r10.loc[r10['ratio'] < 0.5, 'b_new'].quantile(.95):.2f} | "
          f"{r10.loc[(r10['ratio_G'] < 0.5) & (r10['N_G'] >= 10), 'b_G'].quantile(.95):.2f} |")
    a("")
    a("### 2e. Year-over-year stability, Total rPC/75")
    a("")
    a("| Version | Movers r | Stayers r |")
    a("|---|---|---|")
    for v, nmz in (("A", "Current"), ("ZP", "Per type"), ("GR", "Grouped")):
        mv, st, _, _ = yoy(P, f"pc75_{v}", Q)
        a(f"| {nmz} | {mv:.4f} | {st:.4f} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + chr(10))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
