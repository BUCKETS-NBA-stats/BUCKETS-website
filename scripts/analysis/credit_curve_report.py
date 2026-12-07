"""
scripts/analysis/credit_curve_report.py

Writes docs/credit_curve_results.md and figures from the cached fits of
scripts/analysis/credit_curve_fit.py (run `--stage fit` first). Prices the fitted
curves with the step-4 machinery (scripts/analysis/baseline_bounds_test.py).
"""

import os
import pickle
import sys
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.analysis.credit_curve_data as cd
import scripts.analysis.credit_curve_fit as cf
import scripts.analysis.baseline_bounds_test as bb

KEYS, LABEL = cf.KEYS, cf.LABEL
XS = np.array([-0.5, 0.0, 0.5, 1.0, 2.0])
GRIDX = np.linspace(-1.5, 4.0, 111)
RECOVERY_LOG = os.path.join(cd.CACHE_DIR, "recovery.txt")


def band(curves, grid=GRIDX):
    if not curves:
        return None, None
    arr = np.array([cf.s_curve(grid, *sp) for sp in curves])
    return np.percentile(arr, 5, axis=0), np.percentile(arr, 95, axis=0)


def pct(a, q):
    return float(np.percentile(a, q)) if len(a) else np.nan


def report() -> None:
    R = {}
    for k in KEYS:
        path = cf.RESULTS_PKL.replace(".pkl", f"_{k}.pkl")
        if os.path.exists(path):
            with open(path, "rb") as f:
                R[k] = pickle.load(f)
    keys = [k for k in KEYS if k in R]
    d = cd.load()
    pairs = d["pairs"]
    os.makedirs(cf.FIG_DIR, exist_ok=True)

    # ── Figure: curves ────────────────────────────────────────────────────────
    fig, axes = plt.subplots(2, 4, figsize=(18, 8.5))
    for ax, k in zip(axes.flat, keys):
        r = R[k]
        x1 = pairs.loc[pairs["key"] == k, "x1"]
        lo_x, hi_x = np.percentile(x1, 1), np.percentile(x1, 99)
        g = np.linspace(max(lo_x, -1.5), min(hi_x, 4.0), 100)
        cb = r["cov_boot"][:, 1]
        c = r["cov"][cf.PHI_BASE]["share_between_adj"]
        ax.axhspan(pct(cb, 5), pct(cb, 95), color="#BBBBBB", alpha=0.35, label="covariance ratio (90% range)")
        ax.axhline(c, color="#888888", lw=1)
        l2, h2 = band([b[0] for b in r["m2_boot"]], g)
        ax.fill_between(g, l2, h2, color="#4C78A8", alpha=0.18)
        ax.plot(g, cf.s_curve(g, *r["m2"]["s"]), color="#4C78A8", lw=2, label="method 2 curve")
        ax.axhline(r["m2"]["flat_s"], color="#4C78A8", lw=1, ls="--", label="method 2 single share")
        if r["m3_boot"]:
            l3, h3 = band(r["m3_boot"], g)
            ax.fill_between(g, l3, h3, color="#F58518", alpha=0.15)
        ax.plot(g, cf.s_curve(g, *r["m3"]["s"]), color="#F58518", lw=2, label="method 3 curve")
        ax.axvline(0, color="#222", lw=0.6, ls=":")
        ax.set_ylim(0, 1.05)
        ax.set_title(LABEL[k])
        ax.set_xlabel("excess volume x (league-average loads above expected)")
        ax.set_ylabel("player share s(x)")
    axes.flat[-1].axis("off")
    axes.flat[0].legend(fontsize=7, loc="lower right")
    fig.tight_layout()
    fig_path = os.path.join(cf.FIG_DIR, "credit_curves.png")
    fig.savefig(fig_path, dpi=110)
    plt.close(fig)

    # ── Pricing with step-4 machinery ─────────────────────────────────────────
    print("[INFO] Re-running pipeline phases to apply the curves...")
    prep = bb.prepare(verbose=False)
    long = prep["long"]
    curves = {
        "M2flat": {k: cf.FLAT(R[k]["m2"]["flat_s"]) for k in keys},
        "M2": {k: R[k]["m2"]["s"] for k in keys},
        "M3": {k: R[k]["m3"]["s"] for k in keys},
        "COV": {k: cf.FLAT(min(R[k]["cov"][cf.PHI_BASE]["share_between_adj"], 1.0)) for k in keys},
    }
    for nm, sp in curves.items():
        long[f"b_{nm}"] = long["b_A"]
        b = cf.price(long, sp, "from_expected")
        long.loc[b.notna(), f"b_{nm}"] = b[b.notna()]
    zero = cf.price(long, curves["M2flat"], "from_zero")
    long["b_M2zero"] = long["b_A"]; long.loc[zero.notna(), "b_M2zero"] = zero[zero.notna()]
    # Bootstrap range of the flat share -> PC range per player
    lo_sp = {k: cf.FLAT(pct([b[1] for b in R[k]["m2_boot"]], 5)) for k in keys}
    hi_sp = {k: cf.FLAT(pct([b[1] for b in R[k]["m2_boot"]], 95)) for k in keys}
    for nm, sp in (("M2lo", lo_sp), ("M2hi", hi_sp)):
        long[f"b_{nm}"] = long["b_A"]
        b = cf.price(long, sp, "from_expected")
        long.loc[b.notna(), f"b_{nm}"] = b[b.notna()]
    VAR = ["A", "B", "C", "D", "M2flat", "M2", "M3", "COV", "M2zero", "M2lo", "M2hi"]
    P, Q, rate_g, rate_75 = bb.assemble(prep, VAR)
    team_poss = P.groupby("season")["poss"].sum() / 5

    # ── Document ──────────────────────────────────────────────────────────────
    L = []; a = L.append
    a("# Credit curve fit — results")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Scripts:** `scripts/analysis/credit_curve_data.py`, `credit_curve_fit.py`, `credit_curve_report.py`  ")
    a("**Plan step:** 5 of `docs/2026-12-03_baseline_refinement_plan.md` (method described there)  ")
    n = R[keys[0]]["n"]
    a(f"**Pairs:** {n.get('stay', 0)} stayers, {n.get('move', 0)} between-season movers, {n.get('insea', 0)} in-season "
      f"stint pairs (2013-14 to 2025-26). Noise factor φ = {cf.PHI_BASE} (sensitivity φ = 1 and 3).")
    a("")
    a("**Reading s(x):** x is volume minus position-expected volume, in league-average loads (0 = expected). "
      "s(x) is the share of the marginal play at that volume that follows the player when he changes teams, "
      "i.e. the player's share.")
    a("")
    a("![Credit curves](../scripts/analysis/credit_curve_figures/credit_curves.png)")
    a("")

    # 1. Summary
    a("## 1. Player share by method")
    a("")
    a("90% ranges from resampling players. Covariance ratio = average share, no curve assumed.")
    a("")
    a("| Play type | Cov. ratio (between, adj.) | Cov. ratio (in-season) | Dispersion | Method 2 single share | Method 3 single-share equivalent (s at x = 0 … 2) | Curve beats a single share? (method 2 AIC gain) |")
    a("|---|---|---|---|---|---|---|")
    for k in keys:
        r = R[k]; c = r["cov"][cf.PHI_BASE]; cb = r["cov_boot"]
        fl = [b[1] for b in r["m2_boot"]]
        s3 = cf.s_curve(np.array([0.0, 1.0, 2.0]), *r["m3"]["s"])
        a(f"| {LABEL[k]} | {c['share_between_adj']:.2f} ({pct(cb[:,1],5):.2f}–{pct(cb[:,1],95):.2f}) | "
          f"{c['share_insea']:.2f} ({pct(cb[:,2],5):.2f}–{pct(cb[:,2],95):.2f}) | "
          f"{c['share_dispersion']:.2f} ({pct(cb[:,3],5):.2f}–{pct(cb[:,3],95):.2f}) | "
          f"{r['m2']['flat_s']:.2f} ({pct(fl,5):.2f}–{pct(fl,95):.2f}) | "
          f"{' / '.join(f'{v:.2f}' for v in s3)} | {r['m2']['aic_gain_curve']:+.1f} |")
    a("")
    a("AIC gain > ~4 would mean the data support a curve over a single share.")
    a("")

    # 2. Curve values
    a("## 2. Fitted curves s(x)")
    a("")
    a("| Play type | Method | " + " | ".join(f"x = {x:+.1f}" for x in XS) + " |")
    a("|---|---|" + "---|" * len(XS))
    for k in keys:
        r = R[k]
        for nm, sp, boots in (("Method 2", r["m2"]["s"], [b[0] for b in r["m2_boot"]]),
                              ("Method 3", r["m3"]["s"], r["m3_boot"]),
                              ("Method 3 (gamma)", r["m3_gamma"]["s"], [])):
            v = cf.s_curve(XS, *sp)
            lo, hi = band(boots, XS)
            cells = [f"{v[i]:.2f}" + (f" ({lo[i]:.2f}–{hi[i]:.2f})" if lo is not None else "") for i in range(len(XS))]
            a(f"| {LABEL[k]} | {nm} | " + " | ".join(cells) + " |")
    a("")

    # 3. Sensitivity + robustness
    a("## 3. Sensitivity and robustness (method 2 single share unless noted)")
    a("")
    a("| Play type | φ = 1 | φ = 2 (base) | φ = 3 | Cov. in-season φ = 1 / 2 / 3 | No role change (|Δpos| ≤ 0.5) | Between-season movers only | In-season movers only |")
    a("|---|---|---|---|---|---|---|---|")
    for k in keys:
        r = R[k]
        a(f"| {LABEL[k]} | {r['m2_phi'][1.0]['flat_s']:.2f} | {r['m2']['flat_s']:.2f} | {r['m2_phi'][3.0]['flat_s']:.2f} | "
          f"{r['cov'][1.0]['share_insea']:.2f} / {r['cov'][2.0]['share_insea']:.2f} / {r['cov'][3.0]['share_insea']:.2f} | "
          f"{r['m2_rob']['no_role_change']['flat_s']:.2f} | {r['m2_rob']['between_only']['flat_s']:.2f} | "
          f"{r['m2_rob']['insea_only']['flat_s']:.2f} |")
    a("")

    # 4. Same-population check
    a("## 4. Are movers and stayers the same population?")
    a("")
    a("Noise-adjusted mean and SD of period-1 excess, by group.")
    a("")
    a("| Play type | Stayers mean / SD | Between movers mean / SD | In-season movers mean / SD |")
    a("|---|---|---|---|")
    for k in keys:
        pc = R[k]["popcheck"]
        a(f"| {LABEL[k]} | " + " | ".join(f"{pc[g][0]:+.2f} / {pc[g][1]:.2f}" for g in ("stay", "move", "insea")) + " |")
    a("")

    # 5. Method 3 parameters
    a("## 5. Method 3 fitted parameters")
    a("")
    a("κ = CV of true volume around expected; ρ = stayers' year-to-year persistence; ω = real year-to-year change (SD); "
      "ψ = new-team part for movers (SD); ω_in = within-season change for in-season movers (SD). Loss = weighted squared "
      "misfit of the matched moments (stage A: stayers + distribution; stage B: movers).")
    a("")
    a("| Play type | κ | ρ | ω | ψ | ω_in | c stay / move / in-season | Loss A | Loss B |")
    a("|---|---|---|---|---|---|---|---|---|")
    for k in keys:
        f3 = R[k]["m3"]
        a(f"| {LABEL[k]} | {f3['kappa']:.2f} | {f3['rho']:.2f} | {f3['omega']:.2f} | {f3['psi']:.2f} | {f3['omega_in']:.2f} | "
          f"{f3['cs']:+.2f} / {f3['cm']:+.2f} / {f3['ci']:+.2f} | {f3['lossA']:.0f} | {f3['lossB']:.0f} |")
    a("")

    # 6. Recovery test
    if os.path.exists(RECOVERY_LOG):
        a("## 6. Recovery test")
        a("")
        with open(RECOVERY_LOG, encoding="utf-8") as f:
            a(f.read())
        a("")

    # 7. PC impact
    a("## 7. What the fitted shares do to Points Created")
    a("")
    a("Points Created computed as in step 4: plays up to position-expected volume at the play type's own average; "
      "plays above earn credit per the curve (created plays = ∫₀ˣ s). **Main version = method 2 single share.** "
      "PC is Total PC (floor raising adj.).")
    a("")
    a("### League-total shift, per 100 team possessions, vs current (A)")
    a("")
    a("| Play type | B (s = 0) | C (step) | Method 2 single share | Method 2 curve | Method 3 curve | Cov. ratio single share | Single share, credit on every play |")
    a("|---|---|---|---|---|---|---|---|")
    for k in keys + ["all"]:
        lab = LABEL.get(k, "**All seven**")
        cells = [(100 * (P[f"d_{v}_{k}"] - P[f"d_A_{k}"]).groupby(P["season"]).sum() / team_poss).mean()
                 for v in ("B", "C", "M2flat", "M2", "M3", "COV", "M2zero")]
        a(f"| {lab} | " + " | ".join(f"{c:+.2f}" for c in cells) + " |")
    a("")
    a("### Size of the change per player vs current (A), rPC/75")
    a("")
    a("| Play type | Method 2 single share: mean |Δ| | max |Δ| | Method 3: max |Δ| | Step C: max |Δ| |")
    a("|---|---|---|---|---|")
    for k in keys + ["all"]:
        lab = LABEL.get(k, "**All seven**")
        dd = {v: rate_75(P[f"d_{v}_{k}"] - P[f"d_A_{k}"])[Q.index].abs() for v in ("M2flat", "M3", "C")}
        a(f"| {lab} | {dd['M2flat'].mean():.3f} | {dd['M2flat'].max():.2f} | {dd['M3'].max():.2f} | {dd['C'].max():.2f} |")
    a("")
    a("### Outliers: biggest changes vs current, Total rPC/g")
    a("")
    a("Range = PC under the 5th and 95th percentile of the bootstrapped single share.")
    a("")
    for k in keys:
        dd = rate_g(P[f"d_M2flat_{k}"] - P[f"d_A_{k}"])[Q.index]
        idx = dd.abs().nlargest(8).index
        a(f"**{LABEL[k]}**")
        a("")
        a("| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |")
        a("|---|---|---|---|---|---|---|---|")
        for i in idx:
            rr = Q.loc[i]
            def after(v): return rr["pcg_A"] + float(rate_g(P[f"d_{v}_{k}"] - P[f"d_A_{k}"])[i])
            lo_, hi_ = sorted([after("M2lo"), after("M2hi")])
            a(f"| {rr['Player']} | {rr['season']} | {rr['position_index']:.2f} | {rr['pcg_A']:.2f} | {after('M2flat'):.2f} | "
              f"{lo_:.2f}–{hi_:.2f} | {after('M3'):.2f} | {after('C'):.2f} |")
        a("")

    # 8. Validation: mover stability
    a("## 8. Validation: are movers' numbers more stable?")
    a("")
    a("Correlation of Total rPC/75 with the same player's next season (Poss ≥ 600 both). A credit curve that "
      "separates player from context should make movers' numbers more repeatable.")
    a("")
    nxt = {s: cd.SEASONS[i + 1] for i, s in enumerate(cd.SEASONS[:-1])}
    Qn = Q.assign(ns=Q["season"].map(nxt)).dropna(subset=["ns"])
    pr = Qn.merge(Q, left_on=["ns", "PLAYER_ID"], right_on=["season", "PLAYER_ID"], suffixes=("", "_n"))
    pr["moved"] = pr["Tm"] != pr["Tm_n"]
    a(f"{int(pr['moved'].sum())} mover pairs, {int((~pr['moved']).sum())} stayer pairs.")
    a("")
    a("| Variant | Movers r | Stayers r |")
    a("|---|---|---|")
    for v, nm in (("A", "A. Current"), ("B", "B. s = 0"), ("C", "C. Step"), ("D", "D. Step, no position"),
                  ("M2flat", "Method 2 single share"), ("M2", "Method 2 curve"), ("M3", "Method 3 curve"), ("COV", "Cov. ratio single share")):
        mv, st = pr[pr["moved"]], pr[~pr["moved"]]
        a(f"| {nm} | {mv[f'pc75_{v}'].corr(mv[f'pc75_{v}_n']):.4f} | {st[f'pc75_{v}'].corr(st[f'pc75_{v}_n']):.4f} |")
    a("")

    tmp = cf.RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    os.replace(tmp, cf.RESULTS_DOC)
    print(f"[OK]   Written: {cf.RESULTS_DOC}")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    report()
