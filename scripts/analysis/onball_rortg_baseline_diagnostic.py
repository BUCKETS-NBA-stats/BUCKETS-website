"""
scripts/analysis/onball_rortg_baseline_diagnostic.py

Diagnostic: On-Ball rORTG Baseline Components by Season.

Shows why the league-wide median on-ball rORTG is significantly negative.
Every on-ball scoring playtype PPP is below CTG_HC_PPP (the baseline), which
is the structural cause. The baseline includes high-efficiency off-ball plays
(cuts, spot-ups, roll finishes); on-ball scoring is less efficient.

Output:
  Console table
  scripts/analysis/onball_rortg_baseline_diagnostic.csv

Read-only — does not modify any pipeline code.
"""

import os
import sys
import io
import json

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import numpy as np

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

RAW_DIR     = os.path.join(REPO_ROOT, "assets", "data", "raw")
STAGING_DIR = os.path.join(REPO_ROOT, "assets", "data", "staging")
OUT_CSV     = os.path.join(os.path.dirname(__file__), "onball_rortg_baseline_diagnostic.csv")

OB_SLUGS = ["iso", "prballhandler", "postup", "misc"]
OB_NAMES = {"iso": "ISO", "prballhandler": "PNRBH", "postup": "PostUp", "misc": "Misc"}

SEASONS = [
    ("2013-14", "2013-14"), ("2014-15", "2014-15"), ("2015-16", "2015-16"),
    ("2016-17", "2016-17"), ("2017-18", "2017-18"), ("2018-19", "2018-19"),
    ("2019-20", "2019-20"), ("2020-21", "2020-21"), ("2021-22", "2021-22"),
    ("2022-23", "2022-23"), ("2023-24", "2023-24"), ("2024-25", "2024-25"),
    ("2025-26", "2025-26"),
]

rows = []

for season, season_dir in SEASONS:
    raw_path     = os.path.join(RAW_DIR,     season_dir, "regular")
    staging_path = os.path.join(STAGING_DIR, f"{season}__regular.parquet")
    ctg_path     = os.path.join(raw_path, "ctg_league_averages.json")
    pct_path     = os.path.join(raw_path, "pct_ast_pts_in_pa.json")

    if not os.path.exists(staging_path) or not os.path.exists(ctg_path):
        print(f"  {season}: missing files, skipping")
        continue

    # Load config (CTG constants)
    cfg = build_config(ctg_path)
    if os.path.exists(pct_path):
        cfg["PCT_AST_PTS_IN_PA"] = json.load(open(pct_path))["values"]["PCT_AST_PTS_IN_PA"]

    # Load staging, add ScoringShareOfTOV
    stg = pd.read_parquet(staging_path)
    stg = bs.compute_scoring_share_of_tov(stg)

    # ── Per-playtype tab-level scoring PPP ────────────────────────────────────
    slug_ppp   = {}
    slug_plays = {}   # for weighted average
    slug_pts   = {}

    for slug in OB_SLUGS:
        pt = bs.phase1a_playtype(stg, slug)
        total_pts    = pt["pts"].sum()
        total_plays  = pt["scoring_plays"].sum()
        ppp = total_pts / total_plays if total_plays > 0 else float("nan")
        slug_ppp[slug]   = ppp
        slug_plays[slug] = total_plays
        slug_pts[slug]   = total_pts

    # Weighted average OB scoring PPP
    total_ob_pts    = sum(slug_pts.values())
    total_ob_plays  = sum(slug_plays.values())
    ob_scoring_ppp  = total_ob_pts / total_ob_plays if total_ob_plays > 0 else float("nan")

    # ── LG_AVG_PPPA and lg_avg_onball_tov_rate (from Phase 3a) ───────────────
    pt1a_dict       = {pt["slug"]: bs.phase1a_playtype(stg, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, _tr_agg    = bs.phase2_transition(stg, cfg)
    _pt3a, agg3a    = bs.phase3a_passing(stg, pt1a_dict, pt2, cfg)

    lg_avg_pppa         = agg3a["LG_AVG_PPPA"]
    lg_avg_ob_tov_rate  = agg3a["lg_avg_onball_tov_rate"]
    tov_drag            = lg_avg_ob_tov_rate * cfg["CTG_TOV_PENALTY"]

    row = {
        "Season":               season,
        "CTG_HC_PPP":           cfg["CTG_HC_PPP"],
        "ISO Scoring PPP":      slug_ppp["iso"],
        "PNRBH Scoring PPP":    slug_ppp["prballhandler"],
        "PostUp Scoring PPP":   slug_ppp["postup"],
        "Misc Scoring PPP":     slug_ppp["misc"],
        "OB Scoring PPP (wtd)": ob_scoring_ppp,
        "HC Playmaking PPPA":   lg_avg_pppa,
        "Lg Avg OB TOV rate":   lg_avg_ob_tov_rate,
        "CTG_TOV_PENALTY":      cfg["CTG_TOV_PENALTY"],
        "TOV drag per play":    tov_drag,
    }
    rows.append(row)
    print(f"  {season}: done  (CTG_HC_PPP={cfg['CTG_HC_PPP']:.4f}  "
          f"OB_PPP_wtd={ob_scoring_ppp:.4f}  "
          f"LG_PPPA={lg_avg_pppa:.4f}  "
          f"TOV_rate={lg_avg_ob_tov_rate:.4f})")

df = pd.DataFrame(rows)

# ── Print table ───────────────────────────────────────────────────────────────
SEP = "=" * 130
print()
print(SEP)
print("ON-BALL rORTG BASELINE COMPONENTS BY SEASON")
print(SEP)
print()

# Header
h1 = f"  {'Season':<10}  {'CTG_HC':>7}  {'ISO':>7}  {'PNRBH':>7}  {'PostUp':>7}  {'Misc':>7}  {'OB_wtd':>7}  {'PPPA':>7}  {'TOV_rt':>7}  {'TOV_pen':>8}  {'TOV_drag':>9}"
print(h1)
print("  " + "-" * (len(h1) - 2))

for _, r in df.iterrows():
    below = "✓" if r["OB Scoring PPP (wtd)"] < r["CTG_HC_PPP"] else "✗"
    print(
        f"  {r['Season']:<10}  "
        f"{r['CTG_HC_PPP']:>7.4f}  "
        f"{r['ISO Scoring PPP']:>7.4f}  "
        f"{r['PNRBH Scoring PPP']:>7.4f}  "
        f"{r['PostUp Scoring PPP']:>7.4f}  "
        f"{r['Misc Scoring PPP']:>7.4f}  "
        f"{r['OB Scoring PPP (wtd)']:>7.4f}{below} "
        f"{r['HC Playmaking PPPA']:>7.4f}  "
        f"{r['Lg Avg OB TOV rate']:>7.4f}  "
        f"{r['CTG_TOV_PENALTY']:>8.5f}  "
        f"{r['TOV drag per play']:>9.5f}"
    )

print()
print("  ✓ = OB Scoring PPP (wtd) is below CTG_HC_PPP baseline (expected for all seasons)")
print()
print("  Column guide:")
print("    CTG_HC    = CTG half-court PPP (the scoring baseline)")
print("    ISO/PNRBH/PostUp/Misc = tab-level scoring PPP per playtype")
print("    OB_wtd    = weighted avg OB scoring PPP (weighted by scoring plays)")
print("    PPPA      = LG_AVG_PPPA (HC playmaking points per potential assist)")
print("    TOV_rt    = lg avg on-ball TOV rate")
print("    TOV_pen   = CTG_TOV_PENALTY = -OREB_PCT * PUTBACK_PPP")
print("    TOV_drag  = TOV_rt * TOV_pen (negative drag per play from expected TOVs)")
print()

# Summary: gap between OB_wtd and baseline
print("  Structural gap: CTG_HC_PPP - OB Scoring PPP (wtd):")
for _, r in df.iterrows():
    gap = r["CTG_HC_PPP"] - r["OB Scoring PPP (wtd)"]
    print(f"    {r['Season']}: {gap:+.4f} PPP below baseline  →  {gap * 100:+.2f} rORTG points per play "
          f"(= {gap * 100:.2f} rORTG at average volume)")
print()

# ── Save CSV ──────────────────────────────────────────────────────────────────
df.to_csv(OUT_CSV, index=False, float_format="%.6f")
print(f"  Saved: {OUT_CSV}")
