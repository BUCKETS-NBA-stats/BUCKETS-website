"""
scripts/site/build_site_csv.py

Writes the copy of a combined CSV that the website loads: every number rounded to the digits the
stat tables show, so pages download a fraction of the full file. The full-precision files
(assets/data/season/*.csv, assets/data/shot-chart/*.csv and the two combined CSVs) stay as they are
for the tests and the analysis scripts.

    python scripts/site/build_site_csv.py --input assets/data/league-table-combined.csv \
        --output assets/data/league-table-site.csv
    python scripts/site/build_site_csv.py --input assets/data/shot-chart-combined.csv \
        --output assets/data/shot-chart-site.csv

The digits follow KINDS in assets/js/stat-tables.js: rPC 2; PC, plays, points, assists, turnovers,
rORTG, rTS, rPE, rTOV, rPlays and percentages 1; shot and free-throw attempts, games, minutes, possessions and
the Ceiling factor whole numbers. A numeric column
that matches no rule stops the build: add a rule here (and check its format in stat-tables.js).
"""

import argparse
from decimal import ROUND_HALF_UP, Decimal
import os
import re
import sys

import pandas as pd

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# (pattern on the column name, digits). First match wins.
RULES = [
    (r" rPC/(g|36|75)$", 2),
    (r"^(Games|Minutes|Possessions|Ceiling factor)$", 0),
    (r" (FGA|FTA)$", 0),
    (r" (PC|Plays|Points|Assists|Turnovers)/(g|36|75)$", 1),
    (r" rORTG$", 1),
    (r" (rTS|rPE|rTOV)$", 1),
    (r" rPlays/(g|36|75)$", 1),
    (r" (creation usage|eFG%|FG%|FT%|TS%|shot share|catch-and-shoot %|playmaking ratio)$", 1),
    (r"^(% Playmaking|On-ball share|Estimated play-type share|Years experience)$", 1),
]


def digits(col: str) -> int | None:
    """Digits to keep for a column, or None if no rule covers it."""
    for pat, d in RULES:
        if re.search(pat, col):
            return d
    return None


def round_like_page(v: pd.Series, d: int) -> pd.Series:
    """Round to d digits the way the page's toFixed() does: on the number's exact binary value, halves
    away from zero (pandas rounds an exact half to even: 0.5 -> 0 where the page shows 1). No -0."""
    q = Decimal(1).scaleb(-d)
    out = v.map(lambda x: x if pd.isna(x) else float(Decimal(x).quantize(q, rounding=ROUND_HALF_UP)))
    return out.astype(float) + 0.0


def round_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Rounded copy of df (read with blanks as NaN and text as text). Raises ValueError for a numeric
    column with no rule."""
    out = df.copy()
    missing = []
    for col in df.columns:
        if df[col].dtype.kind not in "fi":
            continue
        d = digits(col)
        if d is None:
            missing.append(col)
            continue
        v = round_like_page(df[col].astype(float), d)
        out[col] = v.astype("Int64") if d == 0 else v
    if missing:
        raise ValueError(f"No rounding rule for {len(missing)} numeric column(s): {missing[:10]}")
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True, help="Full-precision combined CSV")
    p.add_argument("--output", required=True, help="Rounded CSV for the website")
    args = p.parse_args()

    src = os.path.join(REPO_ROOT, args.input) if not os.path.isabs(args.input) else args.input
    dst = os.path.join(REPO_ROOT, args.output) if not os.path.isabs(args.output) else args.output
    if not os.path.exists(src):
        print(f"[ERROR] Missing input: {src}")
        return 1
    keys = {"Player": str, "Year": str, "Season type": str, "Tm": str}
    df = pd.read_csv(src, keep_default_na=False, na_values=[""], dtype=keys, low_memory=False,
                     float_precision="round_trip")         # read numbers exactly, as the browser does
    try:
        out = round_frame(df)
    except ValueError as e:
        print(f"[ERROR] {e}")
        return 1
    tmp = dst + ".tmp"
    out.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, dst)
    print(f"[OK]   Written: {args.output} ({len(out)} rows, {os.path.getsize(dst) / 1e6:.1f} MB; "
          f"full file {os.path.getsize(src) / 1e6:.1f} MB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
