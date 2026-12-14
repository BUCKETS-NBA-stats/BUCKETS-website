"""
scripts/analysis/fit_connective_volume.py

Connective passing is an off-ball play (docs/playmaking_methodology.md, step 4), so like the off-ball
play types it gets a volume credit: PC = n(p - b), b = avg - s(avg - OB)(n - E)/n. This fits its two
settings the way they were fitted for the other off-ball play types:

  E (expected plays): connective plays per 100 offensive possessions as a multiple of the season's league
     rate, a possession-weighted cubic in the Basketball-Reference position index, pooled over 2013-14 to
     2025-26, players with POSS_MIN+ possessions (scripts/analysis/expected_volume_by_position.py).
  s (his share of his volume): how much of a player's connective volume above or below expected follows
     him when he changes teams. Consecutive seasons, players with POSS_MIN+ possessions both years and no
     mid-season trade: cov(excess this season, excess next | moved team) / cov(same | stayed)
     (the covariance ratio of scripts/analysis/credit_curve_fit.py, method 1).

Connective plays come from the passing split (scripts/calculate/passing_split.py).

    .venv/Scripts/python -I scripts/analysis/fit_connective_volume.py
"""

import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import potential_ast_factor, FT_AST_PLAYS_FIRST_SEASON  # noqa: E402
from scripts.calculate import passing_split as ps  # noqa: E402

SEASONS = [f"{y}-{str(y + 1)[2:]}" for y in range(2013, 2026)]
POSS_MIN = 600
EXP_FLOOR = 0.05


def season_rows(season: str) -> pd.DataFrame:
    st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    st = st.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    st.index = st.index.astype("int64")
    bad = st["pbp__BadPassTurnovers"].fillna(0) + st["pbp__BadPassOutOfBoundsTurnovers"].fillna(0)
    tov = st["nba_trad__TOV"].fillna(0)
    tr_tovs = (st["nba_pt_transition__TOV"].fillna(0) * (bad / tov.where(tov > 0)).clip(0, 1).fillna(0)).clip(upper=bad)
    ft = (st["nba_pass__AST_ADJ"] - st["nba_pass__AST"] - st["nba_pass__SECONDARY_AST"]).fillna(0).clip(lower=0)
    total = (st["nba_pass__POTENTIAL_AST"].fillna(0) * potential_ast_factor(season)
             + ft * float(season >= FT_AST_PLAYS_FIRST_SEASON) + bad)
    sp = ps.split(season, "regular", st, total, tr_tovs, bad - tr_tovs)
    b = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", "bbref_positions.parquet"))
    b = b[b["is_total"].astype(bool) & b["PLAYER_ID"].notna()].drop_duplicates("PLAYER_ID")
    b = b.set_index(b["PLAYER_ID"].astype("int64"))
    out = pd.DataFrame({"poss": st["pbp__OffPoss"].fillna(0), "cn": sp["cn_plays"].reindex(st.index).fillna(0)})
    out["position"] = b["position_index"].reindex(out.index)
    out["team"] = b["bbref_team"].reindex(out.index)
    out["traded"] = b["n_team_rows"].reindex(out.index).fillna(1) > 1
    out["season"] = season
    lg = out["cn"].sum() / out["poss"].sum()
    out["y"] = (out["cn"] / out["poss"].where(out["poss"] > 0)) / lg
    return out.reset_index()


def main():
    D = pd.concat([season_rows(s) for s in SEASONS], ignore_index=True)
    q = D[(D["poss"] >= POSS_MIN) & D["position"].notna() & D["y"].notna()]
    X = np.vander(q["position"].to_numpy(float), 4)
    W = np.sqrt(q["poss"].to_numpy(float))
    coef, *_ = np.linalg.lstsq(X * W[:, None], q["y"].to_numpy(float) * W, rcond=None)
    f = np.poly1d(coef)
    D["e"] = np.clip(f(D["position"].fillna(3.0).to_numpy(float)), EXP_FLOOR, None)
    D["x"] = D["y"] - D["e"]
    yhat = f(q["position"].to_numpy(float))
    r2 = 1 - np.average((q["y"] - yhat) ** 2, weights=q["poss"]) / np.average((q["y"] - np.average(q["y"], weights=q["poss"])) ** 2, weights=q["poss"])
    print("EXP_VOLUME_COEFS['connective'] =", tuple(round(float(c), 6) for c in coef), f"(weighted R2 {r2:.3f})")
    for p in (1, 2, 3, 4, 5):
        print(f"  position {p}: expected {f(p):.2f} x league rate")
    # pairs
    D["yr"] = D["season"].str[:4].astype(int)
    nxt = D.assign(yr=D["yr"] - 1)
    P = D.merge(nxt, on=["PLAYER_ID", "yr"], suffixes=("1", "2"))
    P = P[(P["poss1"] >= POSS_MIN) & (P["poss2"] >= POSS_MIN) & ~P["traded1"] & ~P["traded2"]
          & P["team1"].notna() & P["team2"].notna()]
    P["group"] = np.where(P["team1"] == P["team2"], "stay", "move")

    def share(g):
        m = {k: np.cov(v["x1"], v["x2"])[0, 1] for k, v in g.groupby("group")}
        return m["move"] / m["stay"]
    s = share(P)
    ids = P["PLAYER_ID"].unique()
    idx = P.groupby("PLAYER_ID").indices
    rng = np.random.default_rng(1)
    boots = [share(P.iloc[np.concatenate([idx[i] for i in rng.choice(ids, len(ids))])]) for _ in range(500)]
    print(f"VOLUME_SHARE['connective'] = {s:.2f} (uncertainty {np.std(boots):.2f}; "
          f"{(P['group'] == 'move').sum()} moves, {(P['group'] == 'stay').sum()} stays)")


if __name__ == "__main__":
    main()
