"""
scripts/calculate/receiver_tovs.py

Expected receiver turnovers after a player's passes: passes that would have led to a shot or a shooting foul
but that the receiver turned over instead (lost the ball, travelled, an offensive foul), not bad passes.
They count as his passing plays worth no points, with the turnover penalty, at the league's rate, since how
turnover-prone his receivers are isn't up to him. They aren't his turnovers: they stay out of his bad passes
and his turnover counts.

The league's rate per completed pass in each context, from the receivers' own plays: turnovers that weren't
bad passes over possessions that ended in a shot or a foul (POSS - TOV), the same units as completed passes.

    connective  catch play types (spot-up, off-screen, handoff, cut, roll/pop): their non-pass turnovers
                (hc_scoring_tovs__*, the build's split of play-type turnovers) over their shot or foul endings
    transition  transition turnovers that weren't bad passes (ScoringShareOfTOV, as Phase 2) over the same
    on-ball     the connective rate x k for each on-ball play type, weighted by his mix of passes out of
                isolation, pick-and-roll and post-ups. k = Synergy's turnover rate after passes out of that
                play type over its rate on all catch plays (both counted the same way, so the share of bad
                passes cancels): about 0.69 for isolations and post-ups, 1.01 for pick-and-rolls.

His mix: Synergy's counts of his passes out of each play type where they exist; elsewhere his own
possessions in each play type x the league's passes out per possession of that type. Seasons without full
Synergy on-ball files take k and passes out per possession from the nearest season with them (2009-10 for
earlier seasons, 2023-24 for later ones).
"""

import os

import numpy as np
import pandas as pd

from scripts.calculate.passing_split import (ONBALL, REPO_ROOT, SYNERGY_LAST_SEASON, _raw)
from scripts.calculate.config import SYNERGY_ONBALL_FIRST_SEASON

CATCH_SLUGS = ["spotup", "offscreen", "handoff", "cut", "prrollman"]
CATCH_SYN = ["Spotup", "OffScreen", "Handoff", "Cut", "PRRollman"]
ONBALL_SLUG = {"Isolation": "iso", "PRBallHandler": "prballhandler", "Postup": "postup"}


def _full_season(season: str) -> str:
    """The nearest season with full Synergy on-ball files."""
    return min(max(season, SYNERGY_ONBALL_FIRST_SEASON), SYNERGY_LAST_SEASON)


def _synergy(season: str, slug: str) -> pd.DataFrame | None:
    p = os.path.join(_raw(season, slug), "synergy_playtypes.parquet")
    if season > SYNERGY_LAST_SEASON or season < SYNERGY_ONBALL_FIRST_SEASON or not os.path.exists(p):
        return None
    sy = pd.read_parquet(p)
    if not all(t + "WithPasses" in set(sy["PLAY_TYPE"]) for t in ONBALL):
        return None
    return sy


def onball_factors(season: str) -> tuple[dict, dict]:
    """(k, passes out per own possession) by on-ball play type, from the regular season's Synergy files
    (the nearest season with full on-ball files)."""
    g = _synergy(_full_season(season), "regular").groupby("PLAY_TYPE")[["POSS", "TOV"]].sum()
    c = g.loc[[t for t in CATCH_SYN if t in g.index]].sum()
    catch = c["TOV"] / (c["POSS"] - c["TOV"])
    k, per_poss = {}, {}
    for t in ONBALL:
        d = g.loc[t + "WithPasses"] - g.loc[t]
        k[t] = float(d["TOV"] / (d["POSS"] - d["TOV"]) / catch)
        per_poss[t] = float(d["POSS"] / g.loc[t, "POSS"])
    return k, per_poss


def league_rates(df_stg: pd.DataFrame, pt2: pd.DataFrame) -> tuple[float, float]:
    """(connective, transition) receiver turnovers per completed pass."""
    st = df_stg.drop_duplicates("PLAYER_ID")
    tov = sum(st[f"hc_scoring_tovs__{t}"].fillna(0.0).sum() for t in CATCH_SLUGS)
    ends = sum((st[f"nba_pt_{t}__POSS"].fillna(0.0) - st[f"nba_pt_{t}__TOV"].fillna(0.0)).sum()
               for t in CATCH_SLUGS)
    tr_ends = (pt2["poss"] - pt2["tov_total"]).sum()
    return float(tov / ends), float(pt2["scoring_tovs"].sum() / tr_ends)


def onball_mix(season: str, slug: str, df_stg: pd.DataFrame, per_poss: dict) -> pd.DataFrame:
    """His passes out of each on-ball play type (columns ONBALL), by PLAYER_ID: Synergy's counts where
    they exist, else his own possessions x the league's passes out per possession."""
    sy = _synergy(season, slug)
    if sy is not None:
        sy = sy[sy["PLAYER_ID"].notna()].copy()
        sy["PLAYER_ID"] = sy["PLAYER_ID"].astype("int64")
        g = sy.groupby(["PLAYER_ID", "PLAY_TYPE"])["POSS"].sum().unstack(fill_value=0.0)
        return pd.DataFrame({t: (g.get(t + "WithPasses", 0.0) - g.get(t, 0.0)).clip(lower=0.0)
                             for t in ONBALL}, index=g.index)
    st = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    st.index = st.index.astype("int64")
    return pd.DataFrame({t: st[f"nba_pt_{ONBALL_SLUG[t]}__POSS"].fillna(0.0) * per_poss[t] for t in ONBALL})


def rates(season: str, slug: str, df_stg: pd.DataFrame, pt2: pd.DataFrame,
          ids: pd.Index) -> tuple[pd.Series, float, float, dict]:
    """(his on-ball rate by PLAYER_ID over ids, connective rate, transition rate, info)."""
    cn, tr = league_rates(df_stg, pt2)
    k, per_poss = onball_factors(season)
    mix = onball_mix(season, slug, df_stg, per_poss).reindex(ids.astype("int64")).fillna(0.0)
    kv = np.array([k[t] for t in ONBALL])
    lg = mix.sum()
    lg_k = float((lg.to_numpy() * kv).sum() / lg.sum()) if lg.sum() > 0 else float(kv.mean())
    w = mix.sum(axis=1)
    his_k = pd.Series((mix.to_numpy() * kv).sum(axis=1), index=mix.index) / w.where(w > 0)
    ob = (cn * his_k.fillna(lg_k)).to_numpy()
    info = {"k": k, "per_poss": per_poss, "league_k": lg_k}
    return pd.Series(ob, index=ids), cn, tr, info
