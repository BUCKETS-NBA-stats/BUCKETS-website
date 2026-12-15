"""
scripts/calculate/passer_share_model.py

Predicts each passer's share of assisted points that came within one dribble, relative to the league's
(his "ratio"), from things the play-by-play and the play types show in every season:

  - where his assisted makes were: points by zone (rim, 3-10 ft, 10-16 ft, 16 ft to the line, corner three;
    above-the-break three is the base). Mid-range assists more often come after the shooter's dribbles.
  - how catch-first his shooters are: the points-weighted share of his shooters' plays that are spot-ups,
    cuts, rolls and off-screens rather than isolations, pick-and-rolls, post-ups and handoffs (Synergy up
    to SYNERGY_LAST_SEASON, NBA.com's play types after), each shooter padded SHOOTER_PAD possessions toward
    the league.
  - how much of his passing came on the ball: Synergy's made shots after his passes out of isolation,
    pick-and-roll and post-ups over Synergy's assists (seasons with Synergy's full on-ball pass files only:
    SYNERGY_ONBALL_FIRST_SEASON to SYNERGY_LAST_SEASON).

His zone mix, shooters' mix and on-ball share are padded toward the league's with K_MIX assisted points,
so a passer with a handful of assists gets a prediction near the league's.

Coefficients come from scripts/analysis/fit_passer_share_model.py (config/passer_share_model.json), fitted
on the seasons where passers' own shares are measured (PASSER_DRIBBLE_FIRST_SEASON on). Two versions: with
the on-ball input (seasons with Synergy) and without it (seasons after).

Used by build_season.py (ast_pts_within_dribble).
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.stage.shot_distances import exact_distance  # noqa: E402
from scripts.calculate.config import SYNERGY_ONBALL_FIRST_SEASON  # noqa: E402

MODEL_PATH = os.path.join(REPO_ROOT, "config", "passer_share_model.json")
ZONES = ["rim", "short", "mid", "long", "corner3", "atb3"]
ZONE_FEATURES = ["z_rim", "z_short", "z_mid", "z_long", "z_corner3"]
CATCH = ["Spotup", "Cut", "PRRollman", "OffScreen"]
CREATE = ["Isolation", "PRBallHandler", "Postup", "Handoff"]
ONBALL = ["Isolation", "PRBallHandler", "Postup"]
SHOOTER_PAD = 20
SYNERGY_LAST_SEASON = "2023-24"


def zone_of(dist: np.ndarray, three: np.ndarray) -> np.ndarray:
    return np.select([three & (dist < 23.75), three, dist < 3, dist < 10, dist < 16],
                     ["corner3", "atb3", "rim", "short", "mid"], "long")


def _raw(season: str, slug: str) -> str:
    return os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)


def _synergy(season: str) -> pd.DataFrame | None:
    p = os.path.join(_raw(season, "regular"), "synergy_playtypes.parquet")
    if season > SYNERGY_LAST_SEASON or not os.path.exists(p):
        return None
    sy = pd.read_parquet(p)
    sy = sy[sy["PLAYER_ID"].notna()].copy()
    sy["PLAYER_ID"] = sy["PLAYER_ID"].astype("int64")
    return sy


def shooter_catch_share(season: str) -> pd.Series:
    """Each shooter's catch-first share of his plays, padded SHOOTER_PAD possessions toward the league."""
    sy = _synergy(season)
    if sy is not None:
        g = sy.groupby(["PLAYER_ID", "PLAY_TYPE"])["POSS"].sum().unstack(fill_value=0)
    else:
        p = os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular__playtypes.parquet")
        pt = pd.read_parquet(p)
        pt["PLAYER_ID"] = pt["PLAYER_ID"].astype("int64")
        g = pt.groupby(["PLAYER_ID", "PLAY_TYPE"])["POSS"].sum().unstack(fill_value=0)
    g = g.reindex(columns=CATCH + CREATE, fill_value=0)
    c, t = g[CATCH].sum(axis=1), g[CATCH + CREATE].sum(axis=1)
    lg = c.sum() / t.sum()
    return (c + SHOOTER_PAD * lg) / (t + SHOOTER_PAD)


def onball_share(season: str) -> pd.Series | None:
    """Synergy's made shots after his on-ball passes over Synergy's assists, by passer (None without Synergy)."""
    sy = _synergy(season)
    ap = os.path.join(_raw(season, "regular"), "synergy_assists.parquet")
    if sy is None or not os.path.exists(ap) or season < SYNERGY_ONBALL_FIRST_SEASON:
        return None
    g = sy.groupby(["PLAYER_ID", "PLAY_TYPE"])["FGM"].sum().unstack(fill_value=0)
    ob = 0.0
    for t in ONBALL:
        if t + "WithPasses" in g:
            ob = ob + (g[t + "WithPasses"] - g.get(t, 0)).clip(lower=0)
    a = pd.read_parquet(ap)
    a = a[(a["SPLIT"] == "All") & a["PLAYER_ID"].notna()]
    ast = a.groupby(a["PLAYER_ID"].astype("int64"))["AST"].sum()
    ob = pd.Series(ob, index=g.index) if np.isscalar(ob) else ob
    return (ob.reindex(ast.index).fillna(0) / ast.where(ast > 0)).clip(0, 1).dropna()


def assisted_shots(season: str, slug: str = "regular") -> pd.DataFrame:
    """Assisted makes in the play-by-play with passer, shooter, points and zone."""
    R = _raw(season, slug)
    p = pd.read_parquet(os.path.join(R, "nba_pbp_shots.parquet"))
    p = p[(p["made"] == 1) & p["assist_id"].notna()].copy()
    chart_p = os.path.join(R, "nba_shot_chart.parquet")
    chart = pd.read_parquet(chart_p) if os.path.exists(chart_p) else None
    dist, _ = exact_distance(p, chart, season)
    three = p["three"].astype(bool).to_numpy()
    p["zone"] = zone_of(dist.to_numpy(float), three)
    p["pts"] = np.where(three, 3.0, 2.0)
    p["passer"] = p["assist_id"].astype("int64")
    p["shooter"] = pd.to_numeric(p["shooter_id"], errors="coerce")
    return p[p["shooter"].notna()].astype({"shooter": "int64"})


def raw_features(season: str, shots: pd.DataFrame | None = None) -> pd.DataFrame:
    """Unpadded features by passer: pts (assisted points), zone shares, catch, onball (NaN without Synergy).
    shots: assisted_shots(season), or a subset of it (the fit's odd/even-game test)."""
    a = assisted_shots(season) if shots is None else shots.copy()
    z = pd.crosstab(a["passer"], a["zone"], values=a["pts"], aggfunc="sum").reindex(columns=ZONES).fillna(0.0)
    pts = z.sum(axis=1)
    f = z.div(pts, axis=0).add_prefix("z_")[ZONE_FEATURES]
    cs = shooter_catch_share(season)
    a["catch"] = a["shooter"].map(cs)
    a["catch"] = a["catch"].fillna(cs.median())
    f["catch"] = (a["catch"] * a["pts"]).groupby(a["passer"]).sum() / a["pts"].groupby(a["passer"]).sum()
    ob = onball_share(season)
    f["onball"] = ob.reindex(f.index) if ob is not None else np.nan
    f["pts"] = pts
    f.index.name = "PLAYER_ID"
    return f


def pad_features(f: pd.DataFrame, k: float) -> pd.DataFrame:
    """Each feature padded toward the league's points-weighted value with k assisted points."""
    out = f.copy()
    w = f["pts"]
    for c in ZONE_FEATURES + ["catch", "onball"]:
        x = f[c]
        if x.isna().all():
            continue
        has = x.notna()
        lg = (x[has] * w[has]).sum() / w[has].sum()
        out[c] = ((x.fillna(lg) * w) + k * lg) / (w + k)
    return out


def load_model(path: str = MODEL_PATH) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def predict(f: pd.DataFrame, coefs: dict) -> pd.Series:
    r = pd.Series(coefs["const"], index=f.index, dtype=float)
    for c, b in coefs.items():
        if c != "const":
            r = r + b * f[c]
    return r


def predicted_ratio(season: str, model: dict | None = None) -> pd.Series:
    """His predicted share within one dribble over the league's, by PLAYER_ID (the play-by-play's passers)."""
    model = model or load_model()
    f = pad_features(raw_features(season), model["K_MIX"])
    version = "with_onball" if f["onball"].notna().any() else "no_onball"
    return predict(f, model[version]).clip(lower=0.0)
