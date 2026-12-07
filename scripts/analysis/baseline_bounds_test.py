"""
scripts/analysis/baseline_bounds_test.py

Step 4 of docs/2026-12-03_baseline_refinement_plan.md — the two-ends test.

For each off-ball play type, putbacks and transition, measures how much Points
Created would change between the two extreme credit curves, before fitting any
curve:

  A. Current      as shipped (build_season.py)
  B. s = 0        baseline = play type's own league average for every play
                  (transition: TR_AVG_PPP)
  C. Step         plays up to the position-expected volume at the own average,
                  plays above it at CTG_HC_PPP

Any sliding curve s(v) lands between B and C, so B-to-C is the most a curve can
move a player's numbers. Per player, play type and season:

    dPC = (B_current - B_variant) x plays

(plays = scoring plays; transition = scoring + playmaking plays, the quantity its
baseline is applied to today). dPC is added to the shipped Total PC
(floor raising adj.), so no pipeline change is needed.

Expected volume comes from step 3: the same possession-weighted cubic of
volume/league rate on the Basketball-Reference position index, refit here with
scripts/analysis/expected_volume_by_position.py's functions. Expected ratio is
clipped at EXP_RATIO_FLOOR. Players without a position index use ratio 1.

Output: docs/baseline_bounds_results.md

Analysis only. Does NOT modify build_season.py, config.py or calculation_spec.md.
"""


import json
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config
import scripts.analysis.expected_volume_by_position as ev

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "baseline_bounds_results.md")
SEASONS = ev.SEASONS
POSS_MIN = ev.POSS_MIN
EXP_RATIO_FLOOR = 0.05
TOP_N = 50
CHURN_SPOTS = 5
BANDS = [(1.0, 2.33, "Guards (1.0–2.33)"), (2.33, 3.67, "Wings (2.33–3.67)"), (3.67, 5.01, "Bigs (3.67–5.0)")]

PLAYTYPES = ev.PLAYTYPES  # (key, label); keys match build_season slugs, plus "transition"
KEYS = [k for k, _ in PLAYTYPES]
LABEL = dict(PLAYTYPES)
VARIANTS = ["A", "B", "C", "D"]


# ── Per-season pipeline run ───────────────────────────────────────────────────

def run_pipeline(season: str) -> tuple[pd.DataFrame, dict, pd.DataFrame]:
    """Run build_season phases 1a–6 exactly as main() does.

    Returns (out_df indexed by PLAYER_ID, cfg-ish meta, per-play-type long frame
    with PLAYER_ID, key, plays, b_current, own_avg, pc_now = today's PC for that play type).
    """
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    df = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    with open(os.path.join(raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as f:
        cfg["PCT_AST_PTS_IN_PA"] = json.load(f)["values"]["PCT_AST_PTS_IN_PA"]
    df = bs.compute_scoring_share_of_tov(df)

    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr_agg = bs.phase2_transition(df, cfg)
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg)
    pt1b = {}
    for pt in bs.PLAYTYPES:
        override = cfg["CTG_HC_PPP"] if pt["slug"] == "offrebound" else None
        pt1b[pt["slug"]] = bs.phase1b_playtype(pt1a[pt["slug"]], agg3a["lg_avg_onball_tov_rate"], cfg, override)
    pt3b = bs.phase3b_passing(pt3a, agg3a, tr_agg["TR_PPP_RATIO"], cfg)
    pt4 = bs.phase4_transition(pt2, pt3b, tr_agg, cfg)
    pt5 = bs.phase5_floor_raising(pt1b, pt3b, df, cfg)
    out = bs.phase6_assemble(pt1b, pt3b, pt4, pt5, df, season, "RS")
    out = out[out["Player"].notna()].copy()
    out.index = out.index.astype("int64")

    frames = []
    for key in KEYS:
        if key == "transition":
            t = pt4[["PLAYER_ID", "total_plays", "baseline_ppp", "points_created"]].rename(
                columns={"total_plays": "plays", "baseline_ppp": "b_current", "points_created": "pc_now"})
            t["own_avg"] = tr_agg["TR_AVG_PPP"]
        else:
            t = pt1b[key][["PLAYER_ID", "scoring_plays", "scoring_ppp_baseline", "tab_avg_scoring_ppp", "pab"]].rename(
                columns={"scoring_plays": "plays", "scoring_ppp_baseline": "b_current", "tab_avg_scoring_ppp": "own_avg",
                         "pab": "pc_now"})
        t["key"] = key
        frames.append(t)
    long = pd.concat(frames, ignore_index=True)
    long["PLAYER_ID"] = long["PLAYER_ID"].astype("int64")
    long["season"] = season
    meta = {"season": season, "HC": cfg["CTG_HC_PPP"], "TR_AVG_PPP": tr_agg["TR_AVG_PPP"],
            "TR_AVG_PLAYS": tr_agg["TR_AVG_PLAYS"],
            **{f"own_{k}": float(long.loc[long["key"] == k, "own_avg"].iloc[0]) for k in KEYS}}
    return out, meta, long


# ── Helpers ───────────────────────────────────────────────────────────────────

def spearman(a: pd.Series, b: pd.Series) -> float:
    return float(a.rank().corr(b.rank()))


def churn(a: pd.Series, b: pd.Series, n: int = TOP_N, spots: int = CHURN_SPOTS) -> tuple[int, int]:
    """Of the top-n by a: how many move more than `spots` places under b; how many leave the top n."""
    ra = a.rank(ascending=False, method="first")
    rb = b.rank(ascending=False, method="first")
    top = ra[ra <= n].index
    moved = int(((ra[top] - rb[top]).abs() > spots).sum())
    left = int((rb[top] > n).sum())
    return moved, left


def fmt(x: float, d: int = 2) -> str:
    return "—" if pd.isna(x) else f"{x:+.{d}f}" if x != 0 else f"{0:.{d}f}"


def prepare(verbose: bool = True) -> dict:
    """Step-3 refit + pipeline rerun for every season; per-player, per-play-type baselines for A–D.
    Reused by step 5 (credit_curve_fit.py) to price fitted curves."""
    panels, metas = [], []
    for s in SEASONS:
        p, m = ev.season_panel(s)
        panels.append(p); metas.append(m)
    allp = pd.concat(panels, ignore_index=True)
    rates = pd.DataFrame(metas).set_index("season")
    q = allp[(allp["poss"] >= POSS_MIN) & allp["position_index"].notna()]
    fits = {k: ev.wfit(q["position_index"].to_numpy(), q[f"ratio_{k}"].to_numpy(), q["poss"].to_numpy())
            for k in KEYS}
    if verbose:
        print(f"[OK]   Refit step-3 expected-volume curves on {len(q)} player-seasons")

    pos = allp[["season", "PLAYER_ID", "position_index", "poss"]].copy()
    pos["PLAYER_ID"] = pos["PLAYER_ID"].astype("int64")

    outs, longs, smeta = [], [], []
    for s in SEASONS:
        out, meta, long = run_pipeline(s)
        out = out.assign(season=s)
        outs.append(out.reset_index().rename(columns={"index": "PLAYER_ID"}))
        longs.append(long); smeta.append(meta)
        if verbose:
            print(f"[OK]   {s}: pipeline rerun, {len(out)} players, HC={meta['HC']:.3f}")
    out = pd.concat(outs, ignore_index=True)
    long = pd.concat(longs, ignore_index=True)
    smeta = pd.DataFrame(smeta).set_index("season")

    chk = []
    for s in SEASONS:
        csv = os.path.join(REPO_ROOT, "assets", "data", "season", f"league-table-20{s.split('-')[1]}.csv")
        if os.path.exists(csv):
            shipped = pd.read_csv(csv, usecols=["Player", "Total rPC/g (floor raising adj.)"])
            mine = out[out["season"] == s][["Player", "Total rPC/g (floor raising adj.)"]]
            m = shipped.merge(mine, on="Player", suffixes=("_csv", "_rerun"))
            chk.append(float((m.iloc[:, 1] - m.iloc[:, 2]).abs().max()))
    if verbose:
        print(f"[INFO] Max |rerun − shipped CSV| Total rPC/g across seasons: {max(chk) if chk else float('nan'):.4f}")

    long = long.merge(pos, on=["season", "PLAYER_ID"], how="left")
    long["rate"] = [rates.at[s, f"rate_{k}"] for s, k in zip(long["season"], long["key"])]
    long["exp_ratio"] = 1.0
    has_pos = long["position_index"].notna()
    for k in KEYS:
        m = has_pos & (long["key"] == k)
        long.loc[m, "exp_ratio"] = np.clip(fits[k](long.loc[m, "position_index"].to_numpy()), EXP_RATIO_FLOOR, None)
    long["exp_plays"] = long["exp_ratio"] * long["rate"] * long["poss"].fillna(0) / 100
    long["HC"] = long["season"].map(smeta["HC"])
    up_to = np.minimum(long["plays"], long["exp_plays"])
    above = (long["plays"] - up_to).clip(lower=0)
    plays_safe = long["plays"].where(long["plays"] > 0)
    long["b_A"] = long["b_current"]
    long["b_B"] = long["own_avg"]
    long["b_C"] = ((up_to * long["own_avg"] + above * long["HC"]) / plays_safe).fillna(long["own_avg"])
    # D: same step, but at league-average volume (ratio 1) for everyone: no position
    lg_plays = long["rate"] * long["poss"].fillna(0) / 100
    up_d = np.minimum(long["plays"], lg_plays)
    long["b_D"] = ((up_d * long["own_avg"] + (long["plays"] - up_d).clip(lower=0) * long["HC"])
                   / plays_safe).fillna(long["own_avg"])
    long["above_plays"] = above
    return {"long": long, "out": out, "pos": pos, "smeta": smeta, "rates": rates, "chk": chk, "fits": fits}


def assemble(prep: dict, variants: list[str]):
    """Per player-season PC under each variant. Each variant needs b_<v> (a baseline per play) or,
    for pricings that are not a per-play baseline, a precomputed d_<v> (PC change vs current) in
    prep['long']. Returns (P, Q, rate_g, rate_75)."""
    long = prep["long"]
    for v in variants:
        if f"b_{v}" in long:
            long[f"d_{v}"] = (long["b_A"] - long[f"b_{v}"]) * long["plays"]  # PC change vs current
    wide = long.pivot_table(index=["season", "PLAYER_ID"], columns="key",
                            values=[f"d_{v}" for v in variants], aggfunc="sum", fill_value=0.0)
    wide.columns = [f"{a}_{b}" for a, b in wide.columns]
    wide = wide.reset_index()

    base_cols = ["season", "PLAYER_ID", "Player", "Tm", "Games", "Possessions",
                 "Total rPC/g (floor raising adj.)", "Total rPC/75 (floor raising adj.)"]
    P = prep["out"][base_cols].merge(wide, on=["season", "PLAYER_ID"], how="left").fillna(
        {c: 0.0 for c in wide.columns if c.startswith("d_")})
    P = P.merge(prep["pos"][["season", "PLAYER_ID", "position_index"]], on=["season", "PLAYER_ID"], how="left")
    P = P.rename(columns={"Total rPC/g (floor raising adj.)": "pcg_A", "Total rPC/75 (floor raising adj.)": "pc75_A",
                          "Possessions": "poss", "Games": "gp"})
    for v in variants:
        P[f"d_{v}_all"] = sum(P[f"d_{v}_{k}"] for k in KEYS)

    def rate_g(x): return x / P["gp"].clip(lower=1)
    def rate_75(x): return x / P["poss"].clip(lower=1e-9) * 75

    for v in variants:
        P[f"pcg_{v}"] = P["pcg_A"] + rate_g(P[f"d_{v}_all"])
        P[f"pc75_{v}"] = P["pc75_A"] + rate_75(P[f"d_{v}_all"])
    Q = P[(P["poss"] >= POSS_MIN) & P["pcg_A"].notna()].copy()
    return P, Q, rate_g, rate_75


def main() -> int:
    prep = prepare()
    long, smeta, chk = prep["long"], prep["smeta"], prep["chk"]
    P, Q, rate_g, rate_75 = assemble(prep, VARIANTS)
    print(f"[INFO] Qualified player-seasons: {len(Q)}")

    # ── Metrics ───────────────────────────────────────────────────────────────
    L = []; a = L.append
    a("# Two-ends test — results")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/baseline_bounds_test.py`  ")
    a("**Plan step:** 4 of `docs/2026-12-03_baseline_refinement_plan.md`  ")
    a(f"**Data:** 2013-14 to 2025-26 regular season. Metrics use {len(Q)} player-seasons with Poss ≥ {POSS_MIN}; "
      "league totals use every player. "
      "175 qualified player-seasons have no NBA.com play-type data at all (the source omits them) and a blank "
      "Total PC in the shipped CSVs; they are excluded. PC is `Total PC (floor raising adj.)`, per game and per 75 possessions.  ")
    a(f"**Pipeline rerun check:** max difference vs the shipped season CSVs = {max(chk) if chk else float('nan'):.4f} rPC/g.")
    a("")
    a("**Variants.** A = current. B = every play at the play type's own league average (s = 0). "
      "C = plays up to the position-expected volume at the own average, plays above at half-court PPP (step rule). "
      "Any sliding curve lands between B and C, so **B → C is the most a curve can move a number.** "
      "For off-ball play types A = B (the half-court floor never binds there). For putbacks, A charges every play at "
      "half-court PPP, so A is the s = 1 end and sits beyond C. For transition, A is today's step at league-average "
      "volume; C moves the step to position-expected volume.")
    a("")

    # League context
    a("## Baselines by season")
    a("")
    a("Half-court PPP and each play type's own average (points per scoring play; transition per play).")
    a("")
    a("| Season | Half court | " + " | ".join(LABEL[k] for k in KEYS) + " |")
    a("|---|---|" + "---|" * len(KEYS))
    for s in SEASONS:
        a(f"| {s} | {smeta.at[s, 'HC']:.3f} | " + " | ".join(f"{smeta.at[s, f'own_{k}']:.3f}" for k in KEYS) + " |")
    a("")

    # 1. Distribution of change (absolute), per play type: B→C, A→B, A→C
    a("## 1. Size of the change per player (absolute)")
    a("")
    a("Absolute change in Total PC for qualified player-seasons, from changing only that play type. "
      "**B → C** is the range a credit curve could cover. A → C and A → B show where today's numbers sit.")
    a("")
    for unit, fn, nm in (("per game", rate_g, "rPC/g"), ("per 75", rate_75, "rPC/75")):
        a(f"### {nm}")
        a("")
        a("| Play type | Comparison | Mean |Δ| | Median |Δ| | 90th pct |Δ| | Max |Δ| | Share with |Δ| ≥ 0.5 |")
        a("|---|---|---|---|---|---|---|")
        for k in KEYS + ["all"]:
            lab = LABEL.get(k, "**All seven together**")
            for c1, c2 in (("B", "C"), ("A", "B"), ("A", "C")):
                d = (fn(P[f"d_{c2}_{k}"] - P[f"d_{c1}_{k}"]))[Q.index].abs()
                if d.max() < 1e-9:
                    a(f"| {lab} | {c1} → {c2} | 0 | 0 | 0 | 0 | 0% |")
                    continue
                a(f"| {lab} | {c1} → {c2} | {d.mean():.3f} | {d.median():.3f} | {d.quantile(.9):.3f} | "
                  f"{d.max():.2f} | {100 * (d >= 0.5).mean():.1f}% |")
        a("")

    # 2. League-total shift
    a("## 2. League-total shift")
    a("")
    a("Total PC added (+) or removed (−) across all players, per 100 team possessions (≈ per team per game). "
      "Mean across seasons, with the range.")
    a("")
    team_poss = P.groupby("season")["poss"].sum() / 5
    a("| Play type | A → B | A → C | B → C | B → C range by season |")
    a("|---|---|---|---|---|")
    for k in KEYS + ["all"]:
        lab = LABEL.get(k, "**All seven together**")
        sh = {}
        for c1, c2 in (("A", "B"), ("A", "C"), ("B", "C")):
            sh[(c1, c2)] = 100 * (P[f"d_{c2}_{k}"] - P[f"d_{c1}_{k}"]).groupby(P["season"]).sum() / team_poss
        bc = sh[("B", "C")]
        a(f"| {lab} | {sh[('A', 'B')].mean():+.2f} | {sh[('A', 'C')].mean():+.2f} | {bc.mean():+.2f} | "
          f"{bc.min():+.2f} to {bc.max():+.2f} |")
    a("")
    # Share of plays above expected
    a("**Volume above position-expected** (share of each play type's plays that C charges at half court):")
    a("")
    a("| Play type | Share of plays above expected | Players with any plays above (qualified) |")
    a("|---|---|---|")
    lq = long.merge(Q[["season", "PLAYER_ID"]], on=["season", "PLAYER_ID"])
    for k in KEYS:
        lk = long[long["key"] == k]; lqk = lq[lq["key"] == k]
        a(f"| {LABEL[k]} | {100 * lk['above_plays'].sum() / lk['plays'].sum():.1f}% | "
          f"{100 * (lqk['above_plays'] > 0).mean():.0f}% |")
    a("")

    # 3. By position band
    a("## 3. Change by position band")
    a("")
    a("Mean change in Total rPC/75 (qualified, possession-weighted), by Basketball-Reference position index.")
    a("")
    a("| Play type | Comparison | " + " | ".join(b[2] for b in BANDS) + " |")
    a("|---|---|" + "---|" * len(BANDS))
    for k in KEYS + ["all"]:
        lab = LABEL.get(k, "**All seven together**")
        for c1, c2 in (("A", "B"), ("A", "C"), ("B", "C")):
            d = rate_75(P[f"d_{c2}_{k}"] - P[f"d_{c1}_{k}"])[Q.index]
            cells = []
            for lo, hi, _ in BANDS:
                m = (Q["position_index"] >= lo) & (Q["position_index"] < hi)
                cells.append(f"{np.average(d[m], weights=Q.loc[m, 'poss']):+.3f}")
            if all(c in ("+0.000", "-0.000") for c in cells):
                continue
            a(f"| {lab} | {c1} → {c2} | " + " | ".join(cells) + " |")
    a("")

    # 4. Top movers
    a("## 4. Biggest movers (Total rPC/g)")
    a("")
    a("Qualified player-seasons. Before = current (A). Putbacks first, since that is where A differs most.")
    a("")

    def movers(title: str, c: str, k: str, n: int = 15):
        d = rate_g(P[f"d_{c}_{k}"] - P[f"d_A_{k}"])[Q.index]
        for direction, idx in (("down", d.nsmallest(n).index), ("up", d.nlargest(n).index)):
            if d[idx].abs().max() < 1e-6:
                continue
            a(f"**{title} — biggest {direction}**")
            a("")
            a("| Player | Season | Pos. index | Total rPC/g now (A) | Change | After |")
            a("|---|---|---|---|---|---|")
            for i in idx:
                r = Q.loc[i]
                a(f"| {r['Player']} | {r['season']} | {r['position_index']:.2f} | {r['pcg_A']:.2f} | "
                  f"{d[i]:+.2f} | {r['pcg_A'] + d[i]:.2f} |")
            a("")

    movers("Putbacks, A → B (s = 0)", "B", "offrebound", 10)
    movers("Putbacks, A → C (step)", "C", "offrebound", 10)
    movers("All seven, A → C (step)", "C", "all")
    movers("All seven, A → B (s = 0)", "B", "all", 10)

    # 4b. Does position matter? C (step at position-expected) vs D (step at league-average volume)
    a("## 4b. Does position matter?")
    a("")
    a("D = the same step rule as C, but the step sits at league-average volume for everyone, ignoring position. "
      "D → C is the effect of position alone. For transition, A → D is the effect of fixing today's threshold "
      "(`TR_AVG_PLAYS`, an average of scoring plays, compared with scoring + playmaking plays) with no other change.")
    a("")
    a("| Play type | Comparison | Mean |Δ| rPC/75 | Max |Δ| rPC/75 | League shift per 100 team poss | "
      + " | ".join(b[2] for b in BANDS) + " |")
    a("|---|---|---|---|---|" + "---|" * len(BANDS))
    for k in KEYS + ["all"]:
        lab = LABEL.get(k, "**All seven together**")
        comps = [("D", "C")] + ([("A", "D")] if k in ("transition", "offrebound", "all") else [])
        for c1, c2 in comps:
            raw = P[f"d_{c2}_{k}"] - P[f"d_{c1}_{k}"]
            d = rate_75(raw)[Q.index]
            shift = (100 * raw.groupby(P["season"]).sum() / team_poss).mean()
            cells = []
            for lo, hi, _ in BANDS:
                m = (Q["position_index"] >= lo) & (Q["position_index"] < hi)
                cells.append(f"{np.average(d[m], weights=Q.loc[m, 'poss']):+.3f}")
            a(f"| {lab} | {c1} → {c2} | {d.abs().mean():.3f} | {d.abs().max():.2f} | {shift:+.2f} | "
              + " | ".join(cells) + " |")
    a("")

    # 5. Relative
    a("## 5. Rankings")
    a("")
    a(f"Spearman rank correlation of Total PC across qualified players, within season, averaged over seasons. "
      f"Top-{TOP_N} churn: of the top {TOP_N} by Total rPC/g under the first variant, how many move more than "
      f"{CHURN_SPOTS} places / drop out of the top {TOP_N} under the second (mean per season).")
    a("")
    a("| Comparison | Spearman rPC/g | Spearman rPC/75 | Top-50 moving > 5 places | Top-50 dropping out |")
    a("|---|---|---|---|---|")
    for c1, c2 in (("B", "C"), ("A", "C"), ("A", "B"), ("D", "C")):
        sg, s75, mv, lf = [], [], [], []
        for s, g in Q.groupby("season"):
            sg.append(spearman(g[f"pcg_{c1}"], g[f"pcg_{c2}"]))
            s75.append(spearman(g[f"pc75_{c1}"], g[f"pc75_{c2}"]))
            m_, l_ = churn(g[f"pcg_{c1}"], g[f"pcg_{c2}"])
            mv.append(m_); lf.append(l_)
        a(f"| {c1} vs {c2} | {np.mean(sg):.4f} | {np.mean(s75):.4f} | {np.mean(mv):.1f} | {np.mean(lf):.1f} |")
    a("")
    a("Per play type (only that play type changed), B vs C:")
    a("")
    a("| Play type | Spearman rPC/75 | Top-50 moving > 5 places | Top-50 dropping out |")
    a("|---|---|---|---|")
    for k in KEYS:
        s75, mv, lf = [], [], []
        for s, g in Q.groupby("season"):
            b_ = g["pc75_A"] + rate_75(g[f"d_B_{k}"] - g[f"d_A_{k}"])
            c_ = g["pc75_A"] + rate_75(g[f"d_C_{k}"] - g[f"d_A_{k}"])
            bg = g["pcg_A"] + rate_g(g[f"d_B_{k}"] - g[f"d_A_{k}"])
            cg = g["pcg_A"] + rate_g(g[f"d_C_{k}"] - g[f"d_A_{k}"])
            s75.append(spearman(b_, c_))
            m_, l_ = churn(bg, cg); mv.append(m_); lf.append(l_)
        a(f"| {LABEL[k]} | {np.mean(s75):.4f} | {np.mean(mv):.1f} | {np.mean(lf):.1f} |")
    a("")

    # Year-over-year stability
    a("### Year-over-year stability")
    a("")
    a("Correlation of each variant's Total rPC/75 with the same player's next season (Poss ≥ 600 both seasons). "
      "Higher = more repeatable. Same test used to set PADDING_VOLUME.")
    a("")
    nxt = {s: SEASONS[i + 1] for i, s in enumerate(SEASONS[:-1])}
    Qn = Q.assign(next_season=Q["season"].map(nxt)).dropna(subset=["next_season"])
    pairs = Qn.merge(Q, left_on=["next_season", "PLAYER_ID"], right_on=["season", "PLAYER_ID"], suffixes=("", "_n"))
    a(f"{len(pairs)} consecutive-season pairs.")
    a("")
    a("| Variant | r (rPC/75) | r (rPC/g) |")
    a("|---|---|---|")
    for v in VARIANTS:
        a(f"| {v} | {pairs[f'pc75_{v}'].corr(pairs[f'pc75_{v}_n']):.4f} | "
          f"{pairs[f'pcg_{v}'].corr(pairs[f'pcg_{v}_n']):.4f} |")
    a("")

    os.makedirs(os.path.dirname(RESULTS_DOC), exist_ok=True)
    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
