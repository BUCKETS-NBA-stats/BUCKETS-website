"""
scripts/calculate/passer_shooter_split.py

Splits the quality of shots set up by a pass between the passer and the shooter, for seasons with
NBA.com per-shot xFG (from XFG_FIRST_SEASON on). Used by build_season.py (Phases 1b, 3a and 4).
Tested in scripts/analysis/shot_quality_split.py (docs/shot_quality_split_results.md).

A passer controls how good a shot he sets up; the shooter controls whether it goes in, and also sets
part of how good it is (where he stands, how he moves, how he finishes). Without this split the shooter
is judged against the play-type average, so he gets credit for the quality his passer created, and the
passer's shot-quality estimate gets credit for quality his shooters created.

Shots. Assisted makes of a kind that can follow a pass within one dribble:
    catch-and-shoot threes, catch-and-shoot twos (jump shots from SQ_CLOSE_FT feet out), and shots
    inside SQ_CLOSE_FT feet. Shots after a dribble move (DRIBBLE_WORDS) and putbacks
    (SQ_PUTBACK_WORDS) are left out.
Misses. Each make with xFG q (floored by kind of shot, shot_quality.xfg_floor) stands in for w = 1/q attempts of that quality, as
    in shot_quality.py, so sums weighted by w are over attempts, misses included.
Quality. y = expected points of the shot (2 or 3 x q) minus the league average for its kind over
    attempts (sum of points / sum of w). Sums to zero within each kind.
Split. Weighted ridge, y = passer part + shooter part, each player once as passer and once as shooter,
    with the equivalent of XFG_PRIOR_MAKES makes at the league average for every player. Each part is
    then centred within each kind of shot so both net to zero across the league.

Outputs:
    from_passers   points, by shooter and tracking column ("cs", "close"): sum over his estimated
                   attempts of his passers' parts. Added to his scoring baseline, so he no longer gets
                   credit for quality his passers created.
    shooters_part  points, by passer: sum over his passes' estimated attempts of his shooters' parts.
                   Taken out of his shot-quality estimate (shot_quality.py).

Spreading a shooter's change across play types. NBA.com doesn't tag shots with play types, so we use
the table of play types by kind of shot from compute_pct_ast_pts.py (docs/pct_ast_pts_in_pa_spec.md):
the weight of play type t for column c is his FGM in t x the share of t's makes in column c x the share
of those that are assisted. Players with no such makes get the league's weights among the play types
where they have a row.
"""

import numpy as np
import pandas as pd

from scripts.calculate.config import has_dribble_move
from scripts.calculate.shot_quality import xfg_floor
from scripts.calculate.compute_pct_ast_pts import (
    FULLY_ASSISTED_DIST, PARTIAL_ASSIST_RATES, PARTIAL_FIXED_DIST,
)

COLUMNS = ("cs", "close")                    # tracking columns: catch-and-shoot, inside 10 ft 0-1 dribble
_COL_IDX = {"cs": 0, "close": 3}
_KIND_COL = {"cs3": "cs", "cs2": "cs", "close": "close"}
_SLUG = {"Spotup": "spotup", "OffScreen": "offscreen", "PRRollman": "prrollman", "Handoff": "handoff",
         "Cut": "cut", "Postup": "postup", "Misc": "misc", "Transition": "transition"}
TR_NON_CS_CLOSE = 0.40                       # transition: share of non-catch-and-shoot makes inside 10 ft, 0-1 dribble


def pass_kind(shots: pd.DataFrame, cfg: dict) -> pd.Series:
    """Kind of shot for those that can follow a pass within one dribble; None for the rest."""
    desc = shots["descriptor"].fillna("").str.lower()
    move = has_dribble_move(shots["descriptor"])
    putback = desc.apply(lambda s: any(w in s for w in cfg["SQ_PUTBACK_WORDS"]))
    near = shots["shot_distance"] < cfg["SQ_CLOSE_FT"]
    jump = shots["sub_type"].eq("Jump Shot")
    k = np.select([move | putback, shots["three"], jump & ~near, near], ["", "cs3", "cs2", "close"], "")
    return pd.Series(k, index=shots.index).replace("", None)


def _ridge(a: pd.DataFrame, lam: float) -> tuple[pd.Series, pd.Series]:
    """Minimise SUM w (y - passer part - shooter part)^2 + lam * SUM parts^2 (normal equations)."""
    P, S = pd.Categorical(a["passer"]), pd.Categorical(a["shooter"])
    k = len(P.categories)
    i, j = P.codes.astype(np.int64), S.codes.astype(np.int64) + k
    w, y = a["w"].to_numpy(), a["y"].to_numpy()
    m = k + len(S.categories)
    A = lam * np.eye(m)
    np.add.at(A, (i, i), w)
    np.add.at(A, (j, j), w)
    np.add.at(A, (i, j), w)
    np.add.at(A, (j, i), w)
    b = np.zeros(m)
    np.add.at(b, i, w * y)
    np.add.at(b, j, w * y)
    coef = np.linalg.solve(A, b)
    return pd.Series(coef[:k], index=P.categories), pd.Series(coef[k:], index=S.categories)


def split(shots: pd.DataFrame, cfg: dict, parts: tuple[pd.Series, pd.Series] | None = None) -> dict:
    """Returns {"from_passers": DataFrame (shooter x COLUMNS), "shooters_part": Series (passer),
    "passer_part": Series, "shooter_part": Series (each player's fitted part, before centring), "info": dict}.

    parts: (passer part, shooter part) by PLAYER_ID to use instead of fitting, for the playoffs (the
    same season's regular-season parts; a player with none gets 0, the league average)."""
    fl = xfg_floor(shots, cfg)
    a = shots[(shots["made"] == 1) & shots["assist_id"].notna()].copy()
    a["kind"] = pass_kind(a, cfg)
    a = a[a["kind"].notna()].copy()
    a["passer"] = a["assist_id"].astype("int64")
    a["shooter"] = a["shooter_id"].astype("int64")
    q = np.maximum(a["xfg"].to_numpy(), fl.loc[a.index].to_numpy())
    a["w"] = 1.0 / q
    a["v"] = np.where(a["three"], 3.0, 2.0)
    lg = a.groupby("kind")[["v", "w"]].sum()
    a["y"] = a["v"] * q - a["kind"].map(lg["v"] / lg["w"])

    lam = cfg["XFG_PRIOR_MAKES"] * a["w"].mean()
    if parts is None:
        pe, se = _ridge(a, lam)
    else:
        pe, se = parts
        pe = pe.reindex(a["passer"].unique()).fillna(0.0)
        se = se.reindex(a["shooter"].unique()).fillna(0.0)
    a["pp"] = a["passer"].map(pe)
    a["sp"] = a["shooter"].map(se)
    for c in ("pp", "sp"):                    # each part nets to zero within each kind
        a[c] = a[c] - a.groupby("kind")[c].transform(lambda s: np.average(s, weights=a.loc[s.index, "w"]))

    a["col"] = a["kind"].map(_KIND_COL)
    a["wpp"] = a["w"] * a["pp"]
    a["wsp"] = a["w"] * a["sp"]
    from_passers = a.pivot_table(index="shooter", columns="col", values="wpp", aggfunc="sum", fill_value=0.0)
    from_passers = from_passers.reindex(columns=list(COLUMNS), fill_value=0.0)
    shooters_part = a.groupby("passer")["wsp"].sum()
    return {"from_passers": from_passers, "shooters_part": shooters_part,
            "passer_part": pe, "shooter_part": se,
            "info": {"makes": len(a), "lambda": lam,
                     "sd_from_passers": float((a["wpp"].groupby(a["shooter"]).sum()).std()),
                     "sd_shooters_part": float(shooters_part.std())}}


def playtype_weights(tr_cs_fraction: float) -> dict[str, tuple[float, float]]:
    """Per play type slug: (weight for catch-and-shoot, weight for close) per FGM."""
    out = {}
    for name, dist in FULLY_ASSISTED_DIST.items():
        out[_SLUG[name]] = tuple(dist[_COL_IDX[c]] for c in COLUMNS)
    for name, dist in PARTIAL_FIXED_DIST.items():
        rates = PARTIAL_ASSIST_RATES[name]
        out[_SLUG[name]] = tuple(dist[_COL_IDX[c]] * rates[_COL_IDX[c]] for c in COLUMNS)
    tr_rates = PARTIAL_ASSIST_RATES["Transition"]
    tr_dist = {"cs": tr_cs_fraction, "close": (1 - tr_cs_fraction) * TR_NON_CS_CLOSE}
    out["transition"] = tuple(tr_dist[c] * tr_rates[_COL_IDX[c]] for c in COLUMNS)
    return out


def spread(from_passers: pd.DataFrame, fgm: pd.DataFrame, has_row: pd.DataFrame,
           weights: dict[str, tuple[float, float]]) -> tuple[pd.DataFrame, float]:
    """
    Spread each shooter's change across his play types.

    Args:
        from_passers: points by shooter x COLUMNS (split()["from_passers"]).
        fgm:          FGM by PLAYER_ID x play type slug (NaN = no row).
        has_row:      bool by PLAYER_ID x slug: the player has a row in that play type (including zero-play rows).
        weights:      playtype_weights().

    Returns (points by PLAYER_ID x slug, absolute points left unspread: players with no row in any of these
    play types, whose change is dropped).
    """
    slugs = list(weights)
    idx = from_passers.index
    f = fgm.reindex(index=idx, columns=slugs).fillna(0.0)
    rows = has_row.reindex(index=idx, columns=slugs).fillna(False).astype(bool)
    out = pd.DataFrame(0.0, index=idx, columns=slugs)
    lost = 0.0
    for i, c in enumerate(COLUMNS):
        wt = pd.DataFrame({s: f[s] * weights[s][i] for s in slugs})
        lg = wt.sum()
        tot = wt.sum(axis=1)
        none = tot <= 0
        fb = rows.astype(float).mul(lg, axis=1)          # league weights among his play types
        wt[none] = fb[none]
        tot = wt.sum(axis=1)
        share = wt.div(tot.where(tot > 0), axis=0).fillna(0.0)
        out += share.mul(from_passers[c], axis=0)
        lost += float(from_passers.loc[tot <= 0, c].abs().sum())
    return out, lost
