"""
scripts/analysis/volume_credit_examples.py

Worked examples of the new baseline formula (step 5 decision in
docs/2026-12-03_baseline_refinement_plan.md), one season, five players per play type picked to span
volume (above / at / below what's expected for his position) and efficiency (above / at / below the
play-type average).

    PC = n (p - b),   b = avg - s (avg - HC) (n - E) / n

(the same as n (p - avg) + s (n - E) (avg - HC)). E = expected plays for his position.
p is the player's points per play after the turnover adjustment the pipeline already makes, so that
n (p - b_current) reproduces today's PC exactly.

Reads the expected plays written by volume_credit_options.py (run that first).
Output: docs/volume_credit_examples.md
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

SEASON = "2024-25"  # 2023-24 raw play types are missing many rows for regular players
POSS_MIN = 2500
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_examples.md")
CASES = [("High volume, efficient", "hi_eff"), ("High volume, inefficient", "hi_ineff"),
         ("At expected, efficient", "mid_eff"), ("At expected, average", "mid_avg"),
         ("Well below expected", "low")]


def pick(d: pd.DataFrame) -> list[tuple[str, int]]:
    """One row index per case; thresholds widen until a candidate exists. No player twice."""
    used, out = set(), []
    for label, case in CASES:
        cand = None
        for widen in (0, 1, 2, 3):
            if case.startswith("hi"):
                c = d[(d["ratio"] >= 2.0 - 0.3 * widen) & (d["n"] >= 40)]
                c = c[c["p_minus"] > 0] if case == "hi_eff" else c[c["p_minus"] < 0]
            elif case.startswith("mid"):
                c = d[(d["ratio"] - 1).abs() <= 0.12 + 0.08 * widen]
            else:  # real rows only: a missing row may be an NBA.com omission, not low volume
                c = d[(d["ratio"] <= 0.4 + 0.15 * widen) & (d["n"] >= 10)]
            c = c[~c.index.isin(used)]
            if len(c):
                cand = c; break
        if cand is None:
            continue
        if case in ("hi_eff", "mid_eff"):
            i = cand["p_minus"].idxmax()
        elif case == "hi_ineff":
            i = cand["p_minus"].idxmin()
        elif case == "mid_avg":
            i = cand["p_minus"].abs().idxmin()
        else:
            i = cand["vol"].idxmin()
        used.add(i); out.append((label, i))
    return out


def main() -> int:
    s, _, _ = sh.load_shares()
    out, meta, long = bb.run_pipeline(SEASON)
    g = pd.read_parquet(os.path.join(cd.CACHE_DIR, "volume_credit_long.parquet"))
    g = g[g["season"] == SEASON]
    long = long.merge(g[["PLAYER_ID", "key", "anc_P", "cov", "position_index", "poss", "d_ZP"]],
                      on=["PLAYER_ID", "key"], how="right")
    long["plays"] = long["plays"].fillna(0.0)
    long["own_avg"] = long["key"].map({k: meta["TR_AVG_PPP"] if k == "transition" else meta[f"own_{k}"] for k in bb.KEYS})
    hc = meta["HC"]

    long["pc_now"] = long["pc_now"].fillna(0.0)
    long["b_current"] = long["b_current"].fillna(long["own_avg"])
    n = long["plays"]
    long["p"] = np.where(n > 0, long["pc_now"] / n.where(n > 0, 1) + long["b_current"], np.nan)
    long["s"] = long["key"].map(s)
    long["n"] = n
    long["p_minus"] = long["p"] - long["own_avg"]
    long["eff"] = (n * long["p_minus"]).fillna(0.0)
    long["gap"] = long["own_avg"] - hc
    long["vol"] = long["s"] * (n - long["anc_P"]) * long["gap"]
    long["pc_new"] = long["eff"] + long["vol"]
    long["ratio"] = n / long["anc_P"]
    err = float(((long["pc_new"] - long["pc_now"]) - long["d_ZP"]).abs().max())
    print(f"[{'OK' if err < 1e-6 else 'WARN'}]   Max |worked change − change in volume_credit_options.py|: {err:.2e}")
    names = out[["Player", "Games"]]
    long = long.join(names, on="PLAYER_ID")
    q = long[long["poss"] >= POSS_MIN]

    L = []; a = L.append
    a(f"# Worked examples — new baseline formula ({SEASON})")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_examples.py` (expected plays from `volume_credit_options.py`)")
    a("")
    a("For each play type, PC is volume times efficiency above a baseline that depends on volume:")
    a("")
    a("    PC = n · (p − b)")
    a("    b  = avg − s·(avg − HC) · (n − E) / n")
    a("")
    a("- **n**: the player's plays of this type (transition: scoring + playmaking plays, as the pipeline counts them).")
    a("- **p**: his points per play, after the turnover adjustment the pipeline already makes.")
    a("- **b**: the baseline points per play for a player with his volume.")
    a("- **avg**: the play type's league points per play this season.")
    a(f"- **HC**: a league half-court possession, {hc:.3f} points this season.")
    a("- **s**: the player's share of the play type's extra value (step 5: one share per play type, the same at every volume).")
    a("- **E**: expected plays: how many plays of this type an average player at his position would get in his possessions.")
    a("")
    a("**How the baseline moves.** s·(avg − HC) is the *credit per extra play*: what one more play of this type "
      "is worth over a half-court possession, times the player's share of it. (n − E)/n is the share of his "
      "plays that are above (or, if negative, below) what's expected for his position. The baseline is the "
      "play-type average minus the credit per extra play times that share:")
    a("")
    a("| Volume | (n − E)/n | Baseline b |")
    a("|---|---|---|")
    a("| Half of expected | −1 | avg + credit per extra play |")
    a("| At expected | 0 | avg |")
    a("| Twice expected | ½ | avg − ½ × credit per extra play |")
    a("| Four times expected | ¾ | avg − ¾ × credit per extra play |")
    a("| Far above expected | → 1 | → avg − credit per extra play = (1 − s)·avg + s·HC |")
    a("")
    a("So a high-volume player is judged against a lower bar, since part of his extra plays are his own doing, "
      "and a low-volume player against a higher one. With zero plays the baseline is undefined but n·b is not: "
      "PC = −s·(avg − HC)·E.")
    a("")
    a(f"Players with {POSS_MIN}+ possessions, chosen to span volume and efficiency. \"Today\" is the current "
      "pipeline: off-ball play types use the play-type average as the baseline, putbacks use half court, and "
      "transition uses a blend at a league-average volume threshold.")
    a("")

    for k in bb.KEYS:
        d = q[q["key"] == k].copy()
        avg = float(d["own_avg"].iloc[0]); sk = s[k]; gap = avg - hc; unit = sk * gap
        d["exc"] = (d["n"] - d["anc_P"]) / d["n"].where(d["n"] > 0)
        d["b_new"] = avg - unit * d["exc"]
        a(f"## {sh.LABEL[k]}")
        a("")
        a(f"avg = {avg:.3f}, HC = {hc:.3f}, s = {sk:.2f} → credit per extra play = {sk:.2f} × ({avg:.3f} − {hc:.3f}) = "
          f"**{unit:.3f}**. Baseline: {avg - unit:.3f} far above expected, {avg - unit / 2:.3f} at twice expected, "
          f"{avg:.3f} at expected, {avg + unit:.3f} at half of expected, and higher still below that.")
        a("")
        a("| Case | Player | n | E | p | Baseline today → new | PC today → new |")
        a("|---|---|---|---|---|---|---|")
        picks = pick(d)
        for label, i in picks:
            r = d.loc[i]
            a(f"| {label} | {r['Player']} | {r['n']:.0f} | {r['anc_P']:.0f} | {r['p']:.3f} | "
              f"{r['b_current']:.3f} → **{r['b_new']:.3f}** | {r['pc_now']:+.1f} → **{r['pc_new']:+.1f}** |")
        a("")
        for label, i in picks:
            r = d.loc[i]
            a(f"- **{r['Player']}** ({label.lower()}): ({r['n']:.0f} − {r['anc_P']:.0f}) / {r['n']:.0f} = "
              f"{r['exc']:+.3f}; b = {avg:.3f} − {unit:.3f} × {r['exc']:+.3f} = {r['b_new']:.3f}; "
              f"PC = {r['n']:.0f} × ({r['p']:.3f} − {r['b_new']:.3f}) = {r['pc_new']:+.1f} "
              f"({r['pc_new'] / max(r['Games'], 1):+.2f}/g over {r['Games']:.0f} games).")
        a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + chr(10))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
