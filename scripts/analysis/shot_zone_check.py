"""
scripts/analysis/shot_zone_check.py

Checks the shot-zone split by context (scripts/calculate/shot_zones.py) against NBA.com's per-shot data,
which names the assister on every make (seasons from XFG_FIRST_SEASON on).

NBA.com doesn't tag shots with play types either, so we compare two groups we can see:
    assisted makes    vs our estimate for Spot-Up, Off-Screen, Roll and Pop, Handoffs, Open Rim
    unassisted makes  vs our estimate for ISO, PNRBH, Post-UP, Misc, Putbacks
for players with 100+ makes in each. Transition shots are in the real groups but not ours.

Prints, for each group: the share of makes placed in the wrong zone (half the sum of absolute
differences in zone shares, averaged over players), the same for giving every play type his overall
zone mix, and the correlation across players of the estimated and real share in each zone.

Analysis only. Does NOT modify the pipeline.

Usage:
    .venv/Scripts/python.exe scripts/analysis/shot_zone_check.py --season 2025-26 --season-type "Regular Season"
"""

import argparse
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402

ASSISTED = ["spotup", "offscreen", "prrollman", "handoff", "cut"]
UNASSISTED = ["iso", "prballhandler", "postup", "misc", "offrebound"]
MIN_MAKES = 100


def estimate_from_staging(st: pd.DataFrame) -> dict[str, pd.DataFrame]:
    d = pd.DataFrame(index=st.index)
    for s in sz.SLUGS:
        for a, b in (("fga", "FGA"), ("fgm", "FGM"), ("fg3m", "FG3M")):
            d[f"{a}_{s}"] = st[f"nba_pt_{s}__{b}"]
    for z in sz.BBREF_ZONES:
        d[f"share_{z}"] = st[f"bbref_sh__pct_fga_{z}"]
        d[f"fg_{z}"] = st[f"bbref_sh__fg_pct_{z}"]
    for k in ("cs", "pu"):
        for x in ("FG2A", "FG2M", "FG3A", "FG3M"):
            d[f"{k}_{x}"] = st[f"nba_trk__{k}_{x}"]
    return sz.estimate(d.astype(float))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True)
    parser.add_argument("--season-type", required=True)
    args = parser.parse_args()
    slug = "regular" if args.season_type == "Regular Season" else "playoffs"

    st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{args.season}__{slug}.parquet"))
          .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
    mk = estimate_from_staging(st)["mk"]

    shots_path = os.path.join(REPO_ROOT, "assets", "data", "raw", args.season, slug, "nba_shot_quality.parquet")
    if not os.path.exists(shots_path):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {shots_path}. Run ingest first.")
    sh = pd.read_parquet(shots_path)
    sh = sh[sh["made"] == 1].copy()
    dist = sh["shot_distance"]
    sh["zone"] = np.select([sh["three"], dist < 3, dist < 10, dist < 16],
                           ["3PT", "0-3 ft", "3-10 ft", "10-16 ft"], "16 ft-3PT")
    sh["ast"] = sh["assist_id"].notna()
    real = (sh.pivot_table(index=["shooter_id", "ast"], columns="zone", values="made", aggfunc="sum", fill_value=0)
            .reindex(columns=sz.ZONES, fill_value=0))
    real_a, real_u = real.xs(True, level="ast"), real.xs(False, level="ast")

    def est_mix(slugs: list[str]) -> pd.DataFrame:
        return mk.loc[:, slugs].T.groupby(level=1).sum().T[sz.ZONES]

    est_a, est_u = est_mix(ASSISTED), est_mix(UNASSISTED)
    ids = est_a.index.intersection(real_a.index).intersection(real_u.index)
    ids = ids[(real_a.loc[ids].sum(axis=1) >= MIN_MAKES) & (real_u.loc[ids].sum(axis=1) >= MIN_MAKES)]

    def norm(x: pd.DataFrame) -> pd.DataFrame:
        return x.div(x.sum(axis=1), axis=0)

    overall = norm(real_a.loc[ids] + real_u.loc[ids])
    print(f"[INFO] {args.season}: {len(ids)} players with {MIN_MAKES}+ assisted and unassisted makes")
    for label, est, act in (("Assisted makes vs assisted-type play types", est_a, real_a),
                            ("Unassisted makes vs on-ball play types + Putbacks", est_u, real_u)):
        e, a = norm(est.loc[ids]), norm(act.loc[ids])
        miss = (e - a).abs().sum(axis=1).mean() / 2
        naive = (overall - a).abs().sum(axis=1).mean() / 2
        cor = {z: round(float(np.corrcoef(e[z], a[z])[0, 1]), 2) for z in sz.ZONES}
        print(f"[OK]   {label}: misplaced {miss:.1%} (his overall mix: {naive:.1%}); correlation by zone {cor}")


if __name__ == "__main__":
    main()
