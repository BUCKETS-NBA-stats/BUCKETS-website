"""
scripts/analysis/xfg_prior_test.py

Tests whether NBA.com's per-shot xFG improves padded PPPA, and how much padding it needs.

Padded PPPA today pulls a passer's actual PPPA toward the league average with K = 400 plays. The
alternative pulls it toward his own shot-quality estimate, worked out from the xFG of the shots
he assisted:

    expected points per attempt = points on his assisted makes / sum over those makes of 1 / xFG

Each made shot with xFG q stands in for 1/q attempts of that quality, so the sum estimates all
the attempts his passes led to, misses included. The estimate is rescaled so the league average
matches league PPPA.

Accuracy is measured the way PADDING_VOLUME was set: predict actual PPPA in a later sample, take
the RMSE across players with 50+ playmaking plays in both, and choose the least padding whose
RMSE is within TOLERANCE of the best.

  - Main test, year over year: 2025-26 predicts 2026-27 to date (the only pair with xFG in both).
  - Second test, odd/even games: one half of each player's 2025-26 games predicts the other half,
    both ways round. This test also picks the estimate's settings (xFG floor, dribble filter, pull
    toward the league), so the year-over-year test doesn't grade its own choices.

Inputs: scripts/analysis/credit_curve_cache/xfg/{season}/ (from scripts/analysis/xfg_fetch.py),
        staging parquet and pct_ast_pts_in_pa.json for both seasons
Output: docs/xfg_prior_test.md
Analysis only. Does NOT modify build_season.py.
"""

import argparse
import glob
import json
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
CACHE = os.path.join(REPO_ROOT, "scripts", "analysis", "credit_curve_cache", "xfg")
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "xfg_prior_test.md")
PADDING_NOW = 400
TOLERANCE = 0.003
FT_AST_PLAY = 0.2
FT_AST_PTS = 1.7
MIN_PLAYS = 50
POSS_MIN = 600
K_GRID = [0, 50, 100, 150, 200, 300, 400, 500, 600, 700, 800, 1000, 1200, 1500, 2000, 3000, 4000, 6000, 10000]
M_GRID = [0, 25, 50, 100, 200]
FLOORS = [0.0, 0.20, 0.30, 0.40, 0.50, 0.60, 1.00]
DRIBBLE_WORDS = ("pullup", "step back", "driving", "fadeaway", "turnaround", "floating")


# ── Data ─────────────────────────────────────────────────────────────────────

def pct_ast(season: str) -> float:
    path = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", "pct_ast_pts_in_pa.json")
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)["values"]["PCT_AST_PTS_IN_PA"]


def load_cache(season: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    d = os.path.join(CACHE, season)
    shots = pd.concat((pd.read_csv(f) for f in glob.glob(os.path.join(d, "games", "*.csv"))), ignore_index=True)
    frames = []
    for f in glob.glob(os.path.join(d, "passing", "*.csv")):
        p = pd.read_csv(f)
        p["game_date"] = os.path.basename(f)[:-4]
        frames.append(p)
    return shots, pd.concat(frames, ignore_index=True)


def season_totals(season: str) -> pd.DataFrame:
    """Season playmaking plays and points per player, as in build_season Phase 3a (turnovers excluded)."""
    stg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    stg = stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    t = stg.set_index("PLAYER_ID")
    out = pd.DataFrame({"Player": t["Player"], "poss": t["pbp__OffPoss"],
                        "plays": t["nba_pass__POTENTIAL_AST"] + FT_AST_PLAY * t["nba_pass__FT_AST"],
                        "pts": t["nba_pass__AST_PTS_CREATED"] * pct_ast(season) + FT_AST_PTS * t["nba_pass__FT_AST"]})
    return out[out["plays"] > 0]


def halves(pas: pd.DataFrame) -> pd.DataFrame:
    """Odd/even split of each player's own game dates."""
    pas = pas.sort_values(["PLAYER_ID", "game_date"]).copy()
    pas["half"] = pas.groupby("PLAYER_ID").cumcount() % 2
    return pas


def by_half(pas: pd.DataFrame, pct: float) -> pd.DataFrame:
    g = pas.groupby(["PLAYER_ID", "half"]).agg(pot=("POTENTIAL_AST", "sum"), ft=("FT_AST", "sum"),
                                                apc=("AST_PTS_CREATED", "sum"))
    g["plays"] = g["pot"] + FT_AST_PLAY * g["ft"]
    g["pts"] = g["apc"] * pct + FT_AST_PTS * g["ft"]
    return g


# ── Shot-quality estimate ────────────────────────────────────────────────────

def assisted_makes(shots: pd.DataFrame, pas: pd.DataFrame, floor: float, drop_dribble: bool) -> pd.DataFrame:
    """Per passer and half: assisted makes, their points, and the sum of 1 / xFG."""
    a = shots[(shots["made"] == 1) & shots["assist_id"].notna()].copy()
    a["PLAYER_ID"] = a["assist_id"].astype("int64")
    if drop_dribble:
        desc = a["descriptor"].fillna("").str.lower()
        a = a[~desc.apply(lambda s: any(w in s for w in DRIBBLE_WORDS))]
    a = a.merge(pas[["PLAYER_ID", "game_date", "half"]], on=["PLAYER_ID", "game_date"], how="inner")
    a["v"] = np.where(a["three"], 3.0, 2.0)
    a["w"] = 1.0 / np.maximum(a["xfg"], floor) if floor > 0 else 1.0 / a["xfg"]
    return a.groupby(["PLAYER_ID", "half"]).agg(n_makes=("v", "size"), v=("v", "sum"), w=("w", "sum"))


def estimate(mk: pd.DataFrame, plays: pd.Series, pts: pd.Series, m0: float) -> pd.Series:
    """Shot-quality estimate per player, in PPPA units (league average = league PPPA).

    m0 extra makes at the league's shot quality pull passers with few assisted makes toward the league.
    """
    mk = mk.reindex(plays.index).fillna({"n_makes": 0, "v": 0.0, "w": 0.0})
    x_lg = mk["v"].sum() / mk["w"].sum()
    v_lg = mk["v"].sum() / mk["n_makes"].sum()
    x = (mk["v"] + m0 * v_lg) / (mk["w"] + m0 * v_lg / x_lg)
    x = x.where(mk["n_makes"] > 0, x_lg)
    return x * (pts.sum() / (x * plays).sum())


def rmse(pred: pd.Series, target: pd.Series) -> float:
    return float(np.sqrt(((pred - target) ** 2).mean()))


def curves(y1_plays, y1_pts, prior, y2_lg, target) -> dict:
    """RMSE by padding amount, toward the league average and toward the estimate."""
    lg = {k: rmse((y2_lg * k + y1_pts) / (y1_plays + k), target) for k in K_GRID}
    pr = {k: rmse((prior * k + y1_pts) / (y1_plays + k), target) for k in K_GRID}
    return {"league": lg, "estimate": pr}


def least_within(c: dict, tol: float = TOLERANCE) -> int:
    best = min(c.values())
    return min(k for k, v in c.items() if v <= best * (1 + tol))


# ── Tests ────────────────────────────────────────────────────────────────────

def odd_even(t: pd.DataFrame, mk: pd.DataFrame, m0: float) -> dict:
    preds = []
    for src, dst in ((0, 1), (1, 0)):
        A, B = t.xs(src, level="half"), t.xs(dst, level="half")
        ids = A.index.intersection(B.index)
        A, B = A.loc[ids], B.loc[ids]
        keep = (A["plays"] >= MIN_PLAYS) & (B["plays"] >= MIN_PLAYS)
        A, B = A[keep], B[keep]
        prior = estimate(mk.xs(src, level="half"), A["plays"], A["pts"], m0)
        preds.append(pd.DataFrame({"plays": A["plays"], "pts": A["pts"], "prior": prior,
                                   "lg": A["pts"].sum() / A["plays"].sum(), "target": B["pts"] / B["plays"]}))
    p = pd.concat(preds)
    c = curves(p["plays"], p["pts"], p["prior"], p["lg"], p["target"])
    c["alone"] = rmse(p["prior"], p["target"])
    c["n"] = len(p) // 2
    return c


def year_over_year(y1: pd.DataFrame, y2: pd.DataFrame, mk_y1: pd.DataFrame, m0: float) -> dict:
    ids = y1.index.intersection(y2.index)
    A, B = y1.loc[ids], y2.loc[ids]
    keep = (A["plays"] >= MIN_PLAYS) & (B["plays"] >= MIN_PLAYS)
    A, B = A[keep], B[keep]
    y2_lg = y2["pts"].sum() / y2["plays"].sum()
    y1_lg = y1["pts"].sum() / y1["plays"].sum()
    prior = estimate(mk_y1, y1["plays"], y1["pts"], m0).loc[A.index] * (y2_lg / y1_lg)
    target = B["pts"] / B["plays"]
    c = curves(A["plays"], A["pts"], prior, y2_lg, target)
    c["alone"] = rmse(prior, target)
    c["n"] = len(A)
    return c


def impact(y1: pd.DataFrame, prior: pd.Series, k_new: int) -> pd.DataFrame:
    """Full-season padded PPPA now vs toward the estimate, qualified players, with change in rPC/75."""
    lg = y1["pts"].sum() / y1["plays"].sum()
    out = y1.copy()
    out["actual"] = out["pts"] / out["plays"]
    out["prior"] = prior
    out["now"] = (lg * PADDING_NOW + out["pts"]) / (out["plays"] + PADDING_NOW)
    out["new"] = (out["prior"] * k_new + out["pts"]) / (out["plays"] + k_new)
    out = out[out["poss"] >= POSS_MIN].copy()
    out["d75"] = (out["new"] - out["now"]) * out["plays"] / out["poss"] * 75
    return out


# ── Report ───────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description="Padding test for a shot-quality target for padded PPPA.")
    ap.add_argument("--season", default="2025-26", help="Season with full xFG data")
    ap.add_argument("--next-season", default="2026-27", help="Following season (year-over-year target)")
    args = ap.parse_args()

    shots, pas = load_cache(args.season)
    pct = pct_ast(args.season)
    pas_h = halves(pas)
    t_half = by_half(pas_h, pct)
    y1 = season_totals(args.season)
    y2 = season_totals(args.next_season)

    # Pick the estimate's settings on the odd/even test (best RMSE at each version's best padding)
    variants = []
    for drop in (False, True):
        for floor in FLOORS:
            mk = assisted_makes(shots, pas_h, floor, drop)
            for m0 in M_GRID:
                c = odd_even(t_half, mk, m0)
                variants.append({"drop": drop, "floor": floor, "m0": m0, "rmse": min(c["estimate"].values()),
                                 "k": min(c["estimate"], key=c["estimate"].get), "c": c})
    best = min(variants, key=lambda v: v["rmse"])
    oe = best["c"]

    # Year over year with those settings (full-season estimate from Y1)
    mk_full = assisted_makes(shots, pas.assign(half=0), best["floor"], best["drop"]).xs(0, level="half")
    yoy = year_over_year(y1, y2, mk_full, best["m0"])
    k_lg_yoy, k_est_yoy = least_within(yoy["league"]), least_within(yoy["estimate"])
    k_lg_oe, k_est_oe = least_within(oe["league"]), least_within(oe["estimate"])

    prior_full = estimate(mk_full, y1["plays"], y1["pts"], best["m0"])
    imp = impact(y1, prior_full, k_est_yoy)
    lg_full = y1["pts"].sum() / y1["plays"].sum()
    q = y1[y1["poss"] >= POSS_MIN]

    def sd_at(k, toward_estimate):
        tgt = prior_full.loc[q.index] if toward_estimate else lg_full
        return float(((tgt * k + q["pts"]) / (q["plays"] + k)).std())

    L = []
    a = L.append
    a("# Shot quality as the padding target for PPPA")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/xfg_prior_test.py` (data from `scripts/analysis/xfg_fetch.py`)  ")
    a(f"**Seasons:** {args.season} (full xFG data) and {args.next_season} to date, regular season")
    a("")
    a("## What is tested")
    a("")
    a(f"Padded PPPA pulls a passer's actual PPPA toward the league average, as if he had {PADDING_NOW} extra plays "
      "at league average. The alternative pulls it toward his own **shot-quality estimate**: the expected points per "
      "attempt of the shots his passes created, worked out from NBA.com's xFG on the shots he assisted.")
    a("")
    a("- Each assisted make with xFG q stands in for 1/q attempts of that quality (a make at 0.25 stands for four "
      "attempts, three of them missed). So **expected points per attempt = points on his assisted makes ÷ the sum of "
      "1/xFG over those makes**. This estimates the quality of all his passes' shots, misses included, and most of "
      "his teammates' shooting luck cancels out.")
    dribble = ("shots described with a dribble move (pull-up, step back, driving, fadeaway, turnaround, floater) left "
               "out, to match the one-dribble rule for potential assists") if best["drop"] else "all assisted makes"
    a(f"- Settings: xFG floored at {best['floor']:.2f} (a rare make at very low xFG would otherwise count as many "
      f"attempts); {dribble}; a passer with few assisted makes is pulled toward the league's shot quality by "
      f"{best['m0']} extra makes.")
    a("- The estimate is rescaled so the league average matches league PPPA (this absorbs free-throw assists, "
      "and-ones and the one-dribble rule).")
    a("")
    a("**How accuracy is measured** (the same way PADDING_VOLUME was set): predict actual PPPA in a later sample, "
      f"take the RMSE across players with {MIN_PLAYS}+ playmaking plays in both, and choose the **least padding whose "
      f"RMSE is within {TOLERANCE:.1%} of the best**.")
    a("")
    a(f"- **Year over year (main test):** {args.season} predicts {args.next_season} to date. {yoy['n']} players.")
    a(f"- **Odd/even games:** one half of each player's {args.season} games predicts the other half, both ways round. "
      f"{oe['n']} players. This test also picked the settings above, so the year-over-year test is independent of "
      "that choice.")
    a("")
    a("## Result")
    a("")
    a("| | Year over year | Odd/even games |")
    a("|---|---|---|")
    a(f"| Toward league average: least padding within {TOLERANCE:.1%} of best | **{k_lg_yoy}** | {k_lg_oe} |")
    a(f"| Toward shot-quality estimate: least padding within {TOLERANCE:.1%} of best | **{k_est_yoy}** | "
      f"{k_est_oe} |")
    a(f"| RMSE, toward league average, {PADDING_NOW} plays (current) | {yoy['league'][PADDING_NOW]:.4f} | "
      f"{oe['league'][PADDING_NOW]:.4f} |")
    a(f"| RMSE, toward league average, best | {min(yoy['league'].values()):.4f} | {min(oe['league'].values()):.4f} |")
    a(f"| RMSE, toward shot-quality estimate, {k_est_yoy} plays | {yoy['estimate'][k_est_yoy]:.4f} | "
      f"{oe['estimate'][k_est_yoy]:.4f} |")
    a(f"| RMSE, toward shot-quality estimate, best | {min(yoy['estimate'].values()):.4f} | "
      f"{min(oe['estimate'].values()):.4f} |")
    a(f"| RMSE, shot-quality estimate alone | {yoy['alone']:.4f} | {oe['alone']:.4f} |")
    a("")
    a("### RMSE by amount of padding")
    a("")
    a("Excess = how far above that column's best RMSE.")
    a("")
    a("| Padding plays | Year over year: toward league | Excess | Toward estimate | Excess | Odd/even: toward league "
      "| Excess | Toward estimate | Excess |")
    a("|---|---|---|---|---|---|---|---|---|")
    bl, be = min(yoy["league"].values()), min(yoy["estimate"].values())
    ol, ob = min(oe["league"].values()), min(oe["estimate"].values())
    for k in K_GRID:
        a(f"| {k} | {yoy['league'][k]:.4f} | {yoy['league'][k] / bl - 1:.1%} | {yoy['estimate'][k]:.4f} | "
          f"{yoy['estimate'][k] / be - 1:.1%} | {oe['league'][k]:.4f} | {oe['league'][k] / ol - 1:.1%} | "
          f"{oe['estimate'][k]:.4f} | {oe['estimate'][k] / ob - 1:.1%} |")
    a("")
    a(f"### Spread of padded PPPA ({args.season}, Poss ≥ {POSS_MIN})")
    a("")
    a(f"Standard deviation across players. Actual (unpadded) PPPA: {(q['pts'] / q['plays']).std():.3f}.")
    a("")
    a("| Padding plays | Toward league average | Toward shot-quality estimate |")
    a("|---|---|---|")
    for k in sorted({PADDING_NOW, k_est_yoy, 1000, 2000, 4000}):
        a(f"| {k} | {sd_at(k, False):.3f} | {sd_at(k, True):.3f} |")
    a("")
    a(f"## What it would change ({args.season})")
    a("")
    a(f"Padded PPPA now ({PADDING_NOW} plays toward the league average) against padded toward each passer's "
      f"shot-quality estimate with {k_est_yoy} plays. The change in Playmaking rPC/75 is approximate: change in padded "
      f"PPPA × playmaking plays (turnovers excluded), per 75 possessions. Poss ≥ {POSS_MIN}.")
    a("")
    a(f"Typical change {imp['d75'].abs().mean():.2f} rPC/75; largest {imp['d75'].abs().max():.2f}.")
    a("")
    for title, part in (("Biggest gains", imp.nlargest(15, "d75")), ("Biggest drops", imp.nsmallest(15, "d75"))):
        a(f"**{title}**")
        a("")
        a("| Player | Plays | Actual PPPA | Shot-quality estimate | Padded now | Padded toward estimate | Change, rPC/75 |")
        a("|---|---|---|---|---|---|---|")
        for _, r in part.iterrows():
            a(f"| {r.Player} | {r.plays:.0f} | {r.actual:.3f} | {r.prior:.3f} | {r.now:.3f} | {r.new:.3f} | "
              f"{r.d75:+.2f} |")
        a("")
    a("## Data")
    a("")
    mk_all = shots[shots["made"] == 1]
    a(f"- {args.season}: {shots['game_id'].nunique()} games with xFG, {len(shots):,} shots, {len(mk_all):,} makes, "
      f"{int(shots['assist_id'].notna().sum()):,} assisted makes (assister from NBA.com's live play-by-play). "
      "Passing totals for the odd/even test come from NBA.com one game date at a time.")
    a(f"- League average xFG {shots['xfg'].mean():.3f}; actual FG% {shots['made'].mean():.3f}.")
    a("")
    a("### Versions of the estimate tried (odd/even test, best padding for each)")
    a("")
    a("| xFG floor | Dribble moves left out | Extra makes toward league | Best padding | RMSE |")
    a("|---|---|---|---|---|")
    for v in sorted(variants, key=lambda v: v["rmse"])[:15]:
        a(f"| {v['floor']:.2f} | {'yes' if v['drop'] else 'no'} | {v['m0']} | {v['k']} | {v['rmse']:.4f} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    print(f"settings floor={best['floor']} drop={best['drop']} m0={best['m0']} | YoY n={yoy['n']}: least within tol "
          f"league={k_lg_yoy} estimate={k_est_yoy} | odd/even: league={k_lg_oe} estimate={k_est_oe}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
