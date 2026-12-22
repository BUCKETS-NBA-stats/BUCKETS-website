"""
scripts/stage/refile_turnovers.py

Synergy's archive (every play-type row up to REFILE_LAST_SEASON) filed more turnovers as Misc than today's
scorekeeping, and fewer on catch plays (spot-up, off-screen, handoff, cut, roll/pop). The turnovers are all
there (play types add up to the box score); they're on the wrong plays. Each season's catch plays are brought
up to today's rates and the turnovers taken from where Synergy over-filed them, each player's own.

Per season and season type:
    level      the season's real turnovers that weren't bad passes (box score less play-by-play bad passes) per
               possession, over today's (REFILE_REFERENCE, NBA.com's play types), with the part its play mix
               explains taken out: mix = the season's play-type shares of possessions (Misc left out) at
               today's non-pass turnovers per possession of each type (NONPASS_TOV_SHARE; transition split
               like all turnovers), over today's.
    target[t]  today's turnovers per possession on catch type t x level
    need[t]    turnovers that lift the league's catch type t to target: (target x POSS - TOV) / (1 - target)
               (each moved turnover brings its possession)
Per player (each team row):
    owed       SUM over catch types of his POSS[t] x (target[t] - league rate[t]) / (1 - target[t]):
               his share of each type's need, by his share of its possessions
    moved      min(his turnovers in the donor play types, owed x c), c set so the league moves SUM(need)
               (c is just above 1: a few players owe more than their donors hold)
    The donor play types give in proportion to his turnovers in each; his catch types take in proportion to
    what each owes. Possessions move with the turnovers, so points, shots and his totals don't change.
Donors: Misc, except where REFILE_DONORS says the season put its extra turnovers elsewhere (the 2005-06
regular season: isolation and transition).
"""

import os

import numpy as np
import pandas as pd

from scripts.calculate.config import NONPASS_TOV_SHARE, REFILE_DONORS, REFILE_LAST_SEASON, REFILE_REFERENCE
from scripts.stage.fill_playtypes import API_TO_SLUG, PLAY_TYPES

CATCH = ["Spotup", "OffScreen", "Handoff", "Cut", "PRRollman"]
STAGING = os.path.join("assets", "data", "staging")


def applies(season: str) -> bool:
    return season <= REFILE_LAST_SEASON


def _real_nonpass(df: pd.DataFrame) -> tuple[float, float]:
    """(turnovers that weren't bad passes, team possessions) from a staging-style frame."""
    d = df.drop_duplicates("PLAYER_ID")
    bad = d["pbp__BadPassTurnovers"].fillna(0).sum() + d["pbp__BadPassOutOfBoundsTurnovers"].fillna(0).sum()
    return float(d["nba_trad__TOV"].fillna(0).sum() - bad), float(d["pbp__OffPoss"].fillna(0).sum() / 5)


def reference(slug: str) -> dict:
    """Today's scorekeeping: rates by play type, real non-pass turnovers per possession, and the
    non-pass turnovers per possession its play mix gives, over REFILE_REFERENCE."""
    lo, hi = REFILE_REFERENCE
    P, T, real, poss, box = {t: 0.0 for t in PLAY_TYPES}, {t: 0.0 for t in PLAY_TYPES}, 0.0, 0.0, 0.0
    for y in range(int(lo[:4]), int(hi[:4]) + 1):
        d = pd.read_parquet(os.path.join(STAGING, f"{y}-{(y + 1) % 100:02d}__{slug}.parquet"))
        for t in PLAY_TYPES:
            P[t] += d[f"nba_pt_{API_TO_SLUG[t]}__POSS"].fillna(0).sum()
            T[t] += d[f"nba_pt_{API_TO_SLUG[t]}__TOV"].fillna(0).sum()
        r, p = _real_nonpass(d)
        real, poss, box = real + r, poss + p, box + d.drop_duplicates("PLAYER_ID")["nba_trad__TOV"].fillna(0).sum()
    rate = {t: T[t] / P[t] for t in PLAY_TYPES}
    npr = _nonpass_rates(rate, real / box)
    return {"rate": rate, "npr": npr, "real": real / poss, "mix": _mix(P, npr)}


def _nonpass_rates(rate: dict, tr_share: float) -> dict:
    return {t: rate[t] * (tr_share if t == "Transition" else NONPASS_TOV_SHARE[API_TO_SLUG[t]])
            for t in PLAY_TYPES if t != "Misc"}


def _mix(P: dict, npr: dict) -> float:
    tot = sum(P[t] for t in npr)
    return sum(P[t] / tot * npr[t] for t in npr)


def refile(cells: pd.DataFrame, df: pd.DataFrame, season: str, slug: str) -> tuple[pd.DataFrame, dict]:
    """cells: the filled play-type table (PLAYER_ID, TEAM_ID, PLAY_TYPE, POSS, TOV, ...); df: the season's
    staging columns so far (box score and play-by-play). Returns re-filed cells and a summary."""
    ref = reference(slug)
    g = cells.groupby("PLAY_TYPE")[["POSS", "TOV"]].sum()
    P, T = g["POSS"].to_dict(), g["TOV"].to_dict()
    real, poss = _real_nonpass(df)
    mix = _mix(P, ref["npr"]) / ref["mix"]
    level = (real / poss) / ref["real"] / mix
    target = {t: level * ref["rate"][t] for t in CATCH}
    short = {t: max(0.0, target[t] - T[t] / P[t]) for t in CATCH}
    need = {t: max(0.0, (target[t] * P[t] - T[t]) / (1 - target[t])) for t in CATCH}
    X = sum(need.values())
    donors = REFILE_DONORS.get((season, slug), ["Misc"])

    key = ["PLAYER_ID", "TEAM_ID"]
    wide = cells.pivot_table(index=key, columns="PLAY_TYPE", values=["POSS", "TOV"], aggfunc="sum", fill_value=0.0)
    owe = pd.DataFrame({t: wide[("POSS", t)] * short[t] / (1 - target[t]) for t in CATCH})
    w = owe.sum(axis=1)
    D = sum(wide[("TOV", d)] for d in donors)
    c = 1.0
    for _ in range(100):
        m = np.minimum(D, c * w)
        if m.sum() <= 0 or abs(m.sum() - X) < 1e-6:
            break
        c *= X / m.sum()
    move = {}
    for d in donors:
        move[d] = -(m * (wide[("TOV", d)] / D.where(D > 0)).fillna(0.0))
    for t in CATCH:
        move[t] = (m * owe[t] / w.where(w > 0)).fillna(0.0)
    mv = pd.DataFrame(move).stack().rename("MOVE")
    mv.index.names = key + ["PLAY_TYPE"]
    out = cells.merge(mv.reset_index(), on=key + ["PLAY_TYPE"], how="left")
    out["MOVE"] = out["MOVE"].fillna(0.0)
    for col in ("POSS", "TOV"):
        out[col] = out[col] + out["MOVE"]
    out = out.rename(columns={"MOVE": "REFILED"})   # turnovers (and possessions) moved onto (+) or off (-) the row
    after = out.groupby("PLAY_TYPE")[["POSS", "TOV"]].sum()
    info = {"level": level, "mix": mix, "moved": float(m.sum()), "needed": X, "scale": c,
            "capped": int((D < c * w - 1e-9).sum()), "donors": donors,
            "catch_rate": (g.loc[CATCH, "TOV"].sum() / g.loc[CATCH, "POSS"].sum(),
                           after.loc[CATCH, "TOV"].sum() / after.loc[CATCH, "POSS"].sum()),
            "donor_rate": {d: (T[d] / P[d], after.loc[d, "TOV"] / after.loc[d, "POSS"]) for d in donors}}
    return out, info
