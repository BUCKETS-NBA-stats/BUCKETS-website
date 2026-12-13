"""
scripts/calculate/shot_quality.py

Each passer's shot-quality estimate, the padding target for PPPA in seasons with NBA.com
per-shot xFG (from XFG_FIRST_SEASON on). Used by build_season.py Phase 3a.

The estimate is the expected points per attempt of the shots his passes created:

    estimate = (points on his assisted makes + m·v) / (sum of 1 / xFG over those makes + m·v / x)

    - Each assisted make with xFG q stands in for 1/q attempts of that quality, so the sum of 1/q
      estimates all the attempts his passes led to, misses included, and points ÷ attempts is
      expected points per attempt. Teammates' shooting luck mostly cancels out.
    - xFG is floored by kind of shot (xfg_floor: threes, and twos by distance), at the point only
      the hardest XFG_FLOOR_PCTL of that kind's shots fall below, so a rare make on a very hard shot
      can't count as many attempts.
    - Shots whose play-by-play descriptor shows a dribble move (DRIBBLE_WORDS) are left out,
      to match the one-dribble rule for potential assists.
    - m = XFG_PRIOR_MAKES extra makes at the league's shot quality (x = league expected points per
      attempt, v = league points per assisted make) pull passers with few assisted makes toward
      the league. A passer with no assisted makes gets the league value.

From XFG_FIRST_SEASON on, the part of the shot quality his shooters created is taken out of the
points (passer_shooter_split.py), so the estimate keeps only the quality he created.

Phase 3a rescales the estimate so its league average (weighted by playmaking plays) equals
LG_AVG_PPPA, which absorbs free-throw assists, and-ones and the one-dribble share.

Settings were chosen in scripts/analysis/xfg_prior_test.py.
"""

import os

import numpy as np
import pandas as pd

from scripts.calculate.config import has_dribble_move


def xfg_floor(shots: pd.DataFrame, cfg: dict) -> pd.Series:
    """Each shot's xFG floor: the XFG_FLOOR_PCTL point of xFG over the season's shots of its kind
    without a dribble word (made and missed). Kinds: threes, and twos by distance (XFG_FLOOR_EDGES_FT)."""
    d = shots["shot_distance"].fillna(0).to_numpy()
    e = cfg["XFG_FLOOR_EDGES_FT"]
    kind = np.where(shots["three"].astype(bool).to_numpy(), "three",
                    np.select([d < x for x in e], [f"two<{x}" for x in e], f"two{e[-1]}+"))
    kind = pd.Series(kind, index=shots.index)
    base = ~has_dribble_move(shots["descriptor"])
    floors = shots.loc[base, "xfg"].groupby(kind[base]).quantile(cfg["XFG_FLOOR_PCTL"])
    return kind.map(floors).fillna(0.0)


def load_shot_quality(path: str) -> pd.DataFrame:
    """Per-shot xFG with assisters (scripts/ingest/nba_shot_quality.py)."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing shot quality file: {path}. Run scripts/ingest/nba_shot_quality.py first.")
    return pd.read_parquet(path, columns=["xfg", "made", "three", "assist_id", "descriptor", "shooter_id",
                                          "sub_type", "shot_distance"])


def shot_quality_estimate(shots: pd.DataFrame, cfg: dict,
                          shooters_part: pd.Series | None = None,
                          prior: pd.Series | None = None) -> tuple[pd.Series, float]:
    """
    Returns (estimate by passer PLAYER_ID, league value for passers with no assisted makes),
    both in expected points per attempt (before Phase 3a's rescale to PPPA units).

    shooters_part: points by passer from passer_shooter_split.split(), the part of his passes' shot
    quality that his shooters created. Taken out of the points on his assisted makes, so the
    estimate keeps only the quality he created.

    prior: by passer, the quality the extra makes are at instead of the league's (the playoffs use
    each passer's regular-season estimate; a passer with none gets the league's).
    """
    fl = xfg_floor(shots, cfg)
    a = shots[(shots["made"] == 1) & shots["assist_id"].notna()].copy()
    a = a[~has_dribble_move(a["descriptor"])]
    a["PLAYER_ID"] = a["assist_id"].astype("int64")
    a["v"] = np.where(a["three"], 3.0, 2.0)
    a["w"] = 1.0 / np.maximum(a["xfg"], fl.loc[a.index])
    g = a.groupby("PLAYER_ID").agg(n=("v", "size"), v=("v", "sum"), w=("w", "sum"))
    x_lg = g["v"].sum() / g["w"].sum()
    v_lg = g["v"].sum() / g["n"].sum()
    m = cfg["XFG_PRIOR_MAKES"]
    own = g["v"]
    if shooters_part is not None:
        own = own - shooters_part.reindex(g.index).fillna(0.0)
    x0 = pd.Series(x_lg, index=g.index) if prior is None else prior.reindex(g.index).fillna(x_lg)
    est = (own + m * v_lg) / (g["w"] + m * v_lg / x0)
    return est, float(x_lg)
