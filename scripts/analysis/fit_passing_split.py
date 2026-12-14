"""
scripts/analysis/fit_passing_split.py

Fits the three predictions of the passing split (scripts/calculate/passing_split.py) on seasons where
Synergy counted the answer and every input exists, and writes config/passing_split_model.json.

Each category's plays (Synergy's counts) are fitted by least squares on that category's inputs, players
with FIT_MIN_PLAYS+ passing plays. Each season is then predicted from a fit on the others; the stretch
factor for each category is set so those predicted shares vary as much as the real shares (passers with
300+ plays, weighted by plays), after rescaling the three to his total. The final coefficients use every
fit season.

    .venv/Scripts/python -I scripts/analysis/fit_passing_split.py
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import potential_ast_factor  # noqa: E402
from scripts.calculate import passing_split as ps  # noqa: E402

FIT_SEASONS = ["2020-21", "2021-22", "2022-23"]
FIT_MIN_PLAYS = 50
INPUTS = {
    "onball": ["pt Isolation", "pt PRBallHandler", "pt Postup", "total", "assists",
               "dribbles", "front-court touches", "passes made"],
    "transition": ["fast-break assists", "pt Transition", "pt Transition TOV", "total", "DREB", "STL",
                   "passes made"],
    "connective": ["total", "pt Spotup", "pt OffScreen", "pt Handoff", "pt Cut", "pt PRRollman", "position",
                   "elbow touches", "elbow-touch passes", "paint-touch passes", "front-court touches",
                   "dribbles", "passes made"],
}


def season_frame(season: str) -> pd.DataFrame:
    st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    st = st.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    st.index = st.index.astype("int64")
    bad = st["pbp__BadPassTurnovers"].fillna(0) + st["pbp__BadPassOutOfBoundsTurnovers"].fillna(0)
    tov = st["nba_trad__TOV"].fillna(0)
    bad_share = (bad / tov.where(tov > 0)).clip(0, 1).fillna(0)
    tr_tovs = (st["nba_pt_transition__TOV"].fillna(0) * bad_share).clip(upper=bad)
    total = st["nba_pass__POTENTIAL_AST"].fillna(0) * potential_ast_factor(season) + bad
    X = ps.features(season, "regular", st, total)
    c = ps.counted(season).reindex(X.index).fillna(0.0)
    tr_make = ps.counted(season).attrs["tr_make"]
    X["y onball"] = ps.ONBALL_SHOT_TO_PA * c["ob_fga"] + c["ob_tov"]
    X["y transition"] = c["tr_ast"] / tr_make + tr_tovs.reindex(X.index).fillna(0)
    X["y connective"] = X["total"] - X["y onball"] - X["y transition"]
    X["season"] = season
    return X[X["total"] >= FIT_MIN_PLAYS]


def fit(d: pd.DataFrame) -> dict:
    co = {}
    for c in ps.CATS:
        A = np.c_[np.ones(len(d)), d[INPUTS[c]].to_numpy(float)]
        b, *_ = np.linalg.lstsq(A, d[f"y {c}"].to_numpy(float), rcond=None)
        co[c] = {"const": float(b[0]), **{f: float(x) for f, x in zip(INPUTS[c], b[1:])}}
    return co


def wsd(x, w):
    m = np.average(x, weights=w)
    return float(np.sqrt(np.average((x - m) ** 2, weights=w)))


def main():
    D = pd.concat([season_frame(s) for s in FIT_SEASONS])
    unit = {c: 1.0 for c in ps.CATS}
    # held-out predictions (each season from the others), unstretched
    H = []
    for s in FIT_SEASONS:
        co = fit(D[D["season"] != s])
        te = D[D["season"] == s]
        H.append(ps.predicted_shares(te, {"coefs": co, "stretch": unit}))
    H = pd.concat(H).set_axis(D.index)
    w = D["total"]
    big = (w >= 300).to_numpy()
    real = {c: (D[f"y {c}"] / w).clip(lower=0) for c in ps.CATS}
    k = dict(unit)
    for _ in range(30):
        S = {}
        for c in ps.CATS:
            lg = float((H[c] * w).sum() / w.sum())
            S[c] = (lg + k[c] * (H[c] - lg)).clip(lower=0)
        S = pd.DataFrame(S)
        S = S.div(S.sum(axis=1), axis=0)
        for c in ps.CATS:
            k[c] *= wsd(real[c][big], w[big]) / wsd(S[c][big], w[big])
    miss = sum((S[c] - real[c]).abs() * w for c in ps.CATS).sum() / 2 / w.sum()
    miss0 = sum((H[c] - real[c]).abs() * w for c in ps.CATS).sum() / 2 / w.sum()
    co = fit(D)
    model = {"fit_seasons": FIT_SEASONS, "fit_min_plays": FIT_MIN_PLAYS, "onball_shot_to_pa": ps.ONBALL_SHOT_TO_PA,
             "coefs": {c: {f: round(v, 6) for f, v in co[c].items()} for c in ps.CATS},
             "stretch": {c: round(v, 4) for c, v in k.items()}}
    with open(ps.MODEL_PATH, "w", encoding="utf-8") as fh:
        json.dump(model, fh, indent=2)
    print(f"players {len(D)}; held-out share miss unstretched {miss0:.4f}, stretched {miss:.4f}")
    print("stretch", model["stretch"])
    print("wrote", ps.MODEL_PATH)


if __name__ == "__main__":
    main()
