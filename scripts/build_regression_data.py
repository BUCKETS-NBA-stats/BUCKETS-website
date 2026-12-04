"""
build_regression_data.py
------------------------
Generates assets/data/regression/tov_regression_data.csv by running the
BUCKETS calculation pipeline (phases 1a → 2 → 3a → 3b → 4) for every
available staging parquet and extracting the four intermediate columns
that are not written to the standard season CSV:

    hc_pm_tov   — HC playmaking TOVs   (= pt3b.hc_playmaking_tovs)
    hc_pm_plays — HC playmaking plays  (= pt3b.est_hc_pm_plays_final)
    tr_pm_tov   — TR playmaking TOVs   (= pt4.playmaking_tovs, i.e. transition_playmaking_tovs)
    tr_pm_plays — TR playmaking plays  (= pt4.playmaking_plays, i.e. est_tr_pm_plays_final)

Each row is identified by Player, PLAYER_ID, Season, SeasonType, and
Possessions so the file can be joined back to the main league table or
appended as new seasons arrive.

Usage
-----
Run from the repo root (e.g. C:\\BUCKETS\\dev):
    python scripts/build_regression_data.py

Options:
    --season 2024-25        Build only one season (default: all available)
    --season-type regular   Slug for season type (default: regular)
    --output PATH           Override output CSV path
"""

import argparse
import json
import os
import sys

import pandas as pd

# ---------------------------------------------------------------------------
# Repo-root resolution — mirrors build_season.py's REPO_ROOT
# ---------------------------------------------------------------------------
_HERE      = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT  = os.path.dirname(_HERE)

# Add scripts/calculate to path so we can import build_season functions
sys.path.insert(0, os.path.join(_HERE, "calculate"))

from build_season import (  # noqa: E402
    PLAYTYPES,
    build_config,
    compute_scoring_share_of_tov,
    phase1a_playtype,
    phase2_transition,
    phase3a_passing,
    phase3b_passing,
    phase4_transition,
)

DEFAULT_OUT = os.path.join(REPO_ROOT, "assets", "data", "regression", "tov_regression_data.csv")

# All known seasons in order
ALL_SEASONS = [
    "2013-14", "2014-15", "2015-16", "2016-17", "2017-18",
    "2018-19", "2019-20", "2020-21", "2021-22", "2022-23",
    "2023-24", "2024-25", "2025-26",
]


def build_season_regression(season: str, season_type_slug: str) -> pd.DataFrame | None:
    """
    Run phases 1a → 3b → 4 for one season and return a DataFrame with
    the four regression columns plus player/season identifiers.
    Returns None if required files are missing.
    """
    staging_path = os.path.join(
        REPO_ROOT, "assets", "data", "staging",
        f"{season}__{season_type_slug}.parquet",
    )
    ctg_path = os.path.join(
        REPO_ROOT, "assets", "data", "raw",
        season, season_type_slug, "ctg_league_averages.json",
    )
    pct_ast_path = os.path.join(
        REPO_ROOT, "assets", "data", "raw",
        season, season_type_slug, "pct_ast_pts_in_pa.json",
    )

    for path in (staging_path, ctg_path, pct_ast_path):
        if not os.path.exists(path):
            print(f"  [SKIP] Missing: {path}")
            return None

    print(f"  Loading staging ({season}, {season_type_slug})...")
    df = pd.read_parquet(staging_path)

    with open(pct_ast_path, encoding="utf-8") as f:
        pct_ast_data = json.load(f)
    pct_ast_pts_in_pa = pct_ast_data["values"]["PCT_AST_PTS_IN_PA"]

    cfg = build_config(ctg_path)
    cfg["PCT_AST_PTS_IN_PA"] = pct_ast_pts_in_pa

    # ScoringShareOfTOV (prereq for all phases)
    df = compute_scoring_share_of_tov(df)

    # Phase 1a
    pt1a: dict[str, pd.DataFrame] = {}
    for pt in PLAYTYPES:
        pt1a[pt["slug"]] = phase1a_playtype(df, pt["slug"])

    # Phase 2 (Transition)
    pt2, tr_agg = phase2_transition(df, cfg)

    # Phase 3a (Passing)
    pt3a, agg3a = phase3a_passing(df, pt1a, pt2, cfg)

    # Phase 3b (HC Playmaking PAB — depends on Phase 3a aggregates)
    pt3b = phase3b_passing(pt3a, agg3a, tr_agg["TR_PPP_RATIO"], cfg)

    # Phase 4 (Transition Playmaking — depends on Phase 3b)
    pt4 = phase4_transition(pt2, pt3b, tr_agg, cfg)

    # ── Extract HC columns from pt3b ─────────────────────────────────────────
    hc = pt3b[["PLAYER_ID", "hc_playmaking_tovs", "est_hc_pm_plays_final"]].copy()
    hc = hc.rename(columns={
        "hc_playmaking_tovs":    "hc_pm_tov",
        "est_hc_pm_plays_final": "hc_pm_plays",
    })

    # ── Extract TR columns from pt4 ──────────────────────────────────────────
    # pt4.playmaking_tovs  = transition_playmaking_tovs  (raw TR playmaking TOV count)
    # pt4.playmaking_plays = est_tr_pm_plays_final       (estimated TR playmaking plays)
    tr = pt4[["PLAYER_ID", "playmaking_tovs", "playmaking_plays"]].copy()
    tr = tr.rename(columns={
        "playmaking_tovs":  "tr_pm_tov",
        "playmaking_plays": "tr_pm_plays",
    })

    # ── Player identifiers from staging ──────────────────────────────────────
    players = (
        df[["PLAYER_ID", "Player", "pbp__OffPoss", "nba_trad__GP"]]
        .dropna(subset=["PLAYER_ID"])
        .drop_duplicates(subset=["PLAYER_ID"])
        .rename(columns={"pbp__OffPoss": "Possessions", "nba_trad__GP": "GP"})
        .copy()
    )
    players["Season"]     = season
    players["SeasonType"] = season_type_slug

    # ── Join everything ───────────────────────────────────────────────────────
    result = (
        players
        .merge(hc, on="PLAYER_ID", how="left")
        .merge(tr, on="PLAYER_ID", how="left")
    )

    for col in ("hc_pm_tov", "hc_pm_plays", "tr_pm_tov", "tr_pm_plays"):
        result[col] = result[col].fillna(0.0)

    col_order = [
        "Player", "PLAYER_ID", "Season", "SeasonType", "Possessions", "GP",
        "hc_pm_tov", "hc_pm_plays",
        "tr_pm_tov", "tr_pm_plays",
    ]
    result = result[col_order]

    print(f"  [OK] {season} ({season_type_slug}): {len(result)} players")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Build TOV regression data CSV")
    parser.add_argument("--season",      default=None, help="Single season to build, e.g. 2024-25")
    parser.add_argument("--season-type", default="regular", help="Season type slug (default: regular)")
    parser.add_argument("--output",      default=DEFAULT_OUT, help=f"Output CSV path (default: {DEFAULT_OUT})")
    args = parser.parse_args()

    seasons = [args.season] if args.season else ALL_SEASONS

    frames = []
    for season in seasons:
        print(f"\nBuilding {season}...")
        result = build_season_regression(season, args.season_type)
        if result is not None:
            frames.append(result)

    if not frames:
        print("\nERROR: No seasons produced output. Check staging parquets exist.")
        return 1

    combined = pd.concat(frames, ignore_index=True)

    os.makedirs(os.path.dirname(args.output), exist_ok=True)
    combined.to_csv(args.output, index=False)
    print(f"\n[OK] Written {len(combined)} rows ({len(frames)} seasons) -> {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
