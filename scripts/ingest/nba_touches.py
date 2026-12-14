"""
scripts/ingest/nba_touches.py

NBA.com player tracking: touches, dribbles, passes made, elbow and paint touches, per player.
Inputs to the three-way split of passing (scripts/calculate/passing_split.py) in seasons without
Synergy's counts. Only the inputs whose league totals didn't step when NBA.com's cameras changed in
2024-25 are used there (checked against box-score possessions: docs/playmaking_methodology.md).

Writes assets/data/raw/{season}/{type}/nba_touches.parquet, one row per player (team rows summed):
    PLAYER_ID, TOUCHES, FRONT_CT_TOUCHES, DRIBBLES (= AVG_DRIB_PER_TOUCH x TOUCHES), PASSES_MADE,
    ELBOW_TOUCHES, ELBOW_TOUCH_PASSES, PAINT_TOUCH_PASSES

NBA.com tracking starts in 2013-14.

    .venv/Scripts/python scripts/ingest/nba_touches.py --season 2025-26 --season-type "Regular Season"
"""

import argparse
import os
import sys
import time

import pandas as pd
from nba_api.stats.endpoints import leaguedashptstats

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_tracking_shots import with_retries  # noqa: E402

MEASURES = {
    "Possessions": {"TOUCHES": "TOUCHES", "FRONT_CT_TOUCHES": "FRONT_CT_TOUCHES"},
    "Passing": {"PASSES_MADE": "PASSES_MADE"},
    "ElbowTouch": {"ELBOW_TOUCHES": "ELBOW_TOUCHES", "ELBOW_TOUCH_PASSES": "ELBOW_TOUCH_PASSES"},
    "PaintTouch": {"PAINT_TOUCH_PASSES": "PAINT_TOUCH_PASSES"},
}


def fetch(season: str, season_type: str, measure: str) -> pd.DataFrame:
    def _call():
        df = leaguedashptstats.LeagueDashPtStats(
            season=season, season_type_all_star=season_type, per_mode_simple="Totals",
            player_or_team="Player", pt_measure_type=measure, timeout=60,
        ).get_data_frames()[0]
        if df.empty:
            raise ValueError(f"Empty {measure} dataframe")
        return df
    return with_retries(_call, f"LeagueDashPtStats {measure}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Pull NBA.com touches, dribbles and passes per player")
    ap.add_argument("--season", required=True)
    ap.add_argument("--season-type", required=True)
    args = ap.parse_args()
    slug = "regular" if args.season_type == "Regular Season" else "playoffs"
    out_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", args.season, slug)
    os.makedirs(out_dir, exist_ok=True)

    out = None
    for measure, cols in MEASURES.items():
        df = fetch(args.season, args.season_type, measure)
        if measure == "Possessions":
            df["DRIBBLES"] = df["AVG_DRIB_PER_TOUCH"].fillna(0) * df["TOUCHES"].fillna(0)
            cols = {**cols, "DRIBBLES": "DRIBBLES"}
        g = df.groupby("PLAYER_ID")[list(cols)].sum().rename(columns=cols)
        out = g if out is None else out.join(g, how="outer")
        time.sleep(1)
    out = out.fillna(0.0).reset_index()
    if len(out) < 150:
        print(f"[ERROR] Only {len(out)} players")
        return 1
    path = os.path.join(out_dir, "nba_touches.parquet")
    out.to_parquet(path, index=False)
    print(f"[OK] Wrote {path} ({len(out)} players; touches {out['TOUCHES'].sum():,.0f}, passes {out['PASSES_MADE'].sum():,.0f})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
