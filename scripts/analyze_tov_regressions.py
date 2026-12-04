"""
analyze_tov_regressions.py
--------------------------
Runs two regressions against the BUCKETS TOV regression CSV:

  Regression 1 (HC):
    X = HC playmaking plays per game  (hc_pm_plays / GP)
    Y = HC playmaking TOV %           (hc_pm_tov / hc_pm_plays)

  Regression 2 (TR):
    X = TR playmaking plays per game  (tr_pm_plays / GP)
    Y = TR playmaking TOV %           (tr_pm_tov / tr_pm_plays)

Players with fewer than MIN_POSS possessions are excluded.
For each regression: pooled + per-season results.
Outputs coefficients, intercept, and R² for each.

Usage
-----
Run from the repo root (e.g. C:\\BUCKETS\\dev):
    python scripts/analyze_tov_regressions.py

Requirements: pandas, scikit-learn (install via pip if missing)
"""

import argparse
import glob
import os
import sys

import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import r2_score

# ---------------------------------------------------------------------------
# Column names in the regression CSV
# ---------------------------------------------------------------------------
HC_TOV_COL   = "hc_pm_tov"    # HC playmaking TOVs (count)
HC_PLAYS_COL = "hc_pm_plays"  # HC playmaking plays (count)
TR_TOV_COL   = "tr_pm_tov"    # TR playmaking TOVs (count)
TR_PLAYS_COL = "tr_pm_plays"  # TR playmaking plays (count)
GP_COL       = "GP"           # Games played
POSS_COL     = "Possessions"  # Possessions played (for filtering)

# Minimum HC/TR plays denominator to include a row (avoids 0-division noise)
MIN_HC_PLAYS = 10
MIN_TR_PLAYS = 5

# Minimum possessions filter
MIN_POSS = 600


def run_regression(df, tov_col, plays_col, gp_col, label, min_plays):
    """
    Regression: Y = TOV%  (tov_col / plays_col)
                X = plays per game  (plays_col / gp_col)

    Rows with plays_col < min_plays are dropped to avoid noisy denominators.
    Returns a result dict, or None if fewer than 5 rows remain.
    """
    sub = df[[tov_col, plays_col, gp_col]].dropna()
    sub = sub[sub[plays_col] >= min_plays]

    if len(sub) < 5:
        print(f"    [{label}] Only {len(sub)} rows after filtering — skipping.")
        return None

    tov_pct   = sub[tov_col] / sub[plays_col]
    plays_pg  = sub[plays_col] / sub[gp_col]

    X = plays_pg.values.reshape(-1, 1)
    y = tov_pct.values

    model = LinearRegression()
    model.fit(X, y)
    y_pred = model.predict(X)
    r2 = r2_score(y, y_pred)

    return {
        "n":            len(sub),
        "intercept":    model.intercept_,
        "coef":         model.coef_[0],
        "r2":           r2,
        "plays_pg_mean": plays_pg.mean(),
        "tov_pct_mean": tov_pct.mean(),
    }


def print_result(label, result):
    if result is None:
        print(f"    [{label}] — insufficient data")
        return
    print(f"    [{label}]  n={result['n']:4d}  "
          f"intercept={result['intercept']:7.4f}  "
          f"coef={result['coef']:8.5f}  "
          f"R²={result['r2']:.4f}  "
          f"(mean plays/g={result['plays_pg_mean']:.2f}, mean TOV%={result['tov_pct_mean']:.3f})")


def main():
    parser = argparse.ArgumentParser(description="HC/TR playmaking TOV% regression analysis")
    parser.add_argument(
        "--data-dir",
        default="assets/data/regression",
        help="Directory containing regression CSV(s) (default: assets/data/regression)",
    )
    parser.add_argument(
        "--pattern",
        default="tov_regression_data.csv",
        help="Glob pattern for input CSV file(s) (default: tov_regression_data.csv)",
    )
    args = parser.parse_args()

    # ------------------------------------------------------------------
    # Find CSV files
    # ------------------------------------------------------------------
    search_path = os.path.join(args.data_dir, args.pattern)
    files = sorted(glob.glob(search_path))

    if not files:
        print(f"ERROR: No files found matching '{search_path}'")
        print("Run scripts/build_regression_data.py first to generate the regression CSV.")
        sys.exit(1)

    print(f"Found {len(files)} file(s):\n  " + "\n  ".join(files))

    # ------------------------------------------------------------------
    # Load, filter to MIN_POSS, and split by season
    # ------------------------------------------------------------------
    all_frames = []
    season_frames = {}

    for f in files:
        df = pd.read_csv(f, low_memory=False)
        df = df[df[POSS_COL] >= MIN_POSS]

        for season_val, season_df in df.groupby("Season"):
            season_label = str(season_val)
            season_frames[season_label] = season_df.copy()
            print(f"  Loaded {season_label}: {len(season_df)} rows (>= {MIN_POSS} poss)")

        all_frames.append(df)

    pooled = pd.concat(all_frames, ignore_index=True)
    print(f"\nPooled: {len(pooled)} rows across {len(season_frames)} seasons")

    # ------------------------------------------------------------------
    # Run regressions
    # ------------------------------------------------------------------
    print("\n" + "="*72)
    print("REGRESSION 1 (HC):  X = HC playmaking plays/g,  Y = HC playmaking TOV%")
    print(f"  (>= {MIN_POSS} poss, >= {MIN_HC_PLAYS} HC plays)")
    print("="*72)

    hc_pooled = run_regression(pooled, HC_TOV_COL, HC_PLAYS_COL, GP_COL, "POOLED", MIN_HC_PLAYS)
    print_result("POOLED", hc_pooled)
    print()

    for season, df in sorted(season_frames.items()):
        res = run_regression(df, HC_TOV_COL, HC_PLAYS_COL, GP_COL, season, MIN_HC_PLAYS)
        print_result(season, res)

    print("\n" + "="*72)
    print("REGRESSION 2 (TR):  X = TR playmaking plays/g,  Y = TR playmaking TOV%")
    print(f"  (>= {MIN_POSS} poss, >= {MIN_TR_PLAYS} TR plays)")
    print("="*72)

    tr_pooled = run_regression(pooled, TR_TOV_COL, TR_PLAYS_COL, GP_COL, "POOLED", MIN_TR_PLAYS)
    print_result("POOLED", tr_pooled)
    print()

    for season, df in sorted(season_frames.items()):
        res = run_regression(df, TR_TOV_COL, TR_PLAYS_COL, GP_COL, season, MIN_TR_PLAYS)
        print_result(season, res)

    print("\nDone.")


if __name__ == "__main__":
    main()
