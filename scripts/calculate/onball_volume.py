"""
scripts/calculate/onball_volume.py

On-ball volume part of the on-ball baseline, used by build_season.py (Phase 6)
(docs/2026-12-03_baseline_refinement_plan.md, step 9; fitted in scripts/analysis/onball_volume_analysis.py).

Every on-ball play starts at the on-ball average. A player who takes more on-ball plays than a random
player would pushes out his teammates' weakest options; one who takes fewer leaves plays for the team's
best remaining options. The volume part credits or charges the gap between the on-ball average and
those plays:

    E   = equal share: 75 x the league's on-ball plays / the league's player possessions
    T   = 5 x E, a team's on-ball load per 75
    E'  = E + (1 - s)(n - E), his expected plays; s = share of the gap due to him (OB_VOLUME_SHARE)
    v(q) = value of a team's k-th on-ball play vs the on-ball average, q = k / T (OB_VOLUME_CURVE)

    volume part per 75 = -integral from E' to n of v(k / T) dk
                       = -T x [V(n / T) - V(E' / T)],  V = antiderivative of v

n is his on-ball plays per 75 (capped at T). Positive for extra plays, negative for missing plays.
The curve rises, so each extra play earns less than each missing play costs; we add the same amount
per possession to every player so the volume part nets to zero across the league each season.

Missing rows. NBA.com drops a player's row for a play type under 10 possessions, so a player with no
on-ball scoring row (isolation, pick-and-roll ball handler, post-up, miscellaneous) counts as having
zero on-ball scoring plays. As for off-ball, the rows are treated as unknown instead (no volume part)
when his expected on-ball scoring plays are at least MISSING_MIN_EXPECTED and his unrecorded
possessions are at least that many: then the plays probably happened and NBA.com lost the rows.

Players covered: everyone with possessions who appears in at least one category. Players without
pbpstats possessions get no volume part (no per-75 basis).
"""

import numpy as np
import pandas as pd


def antiderivative(curve) -> np.poly1d:
    return np.poly1d(curve).integ()


def volume_part_per75(n75, E: float, share: float, curve) -> np.ndarray:
    """Volume part per 75 possessions, before centring."""
    T = 5 * E
    n = np.clip(np.asarray(n75, float), 0.0, T)
    Ep = E + (1 - share) * (n - E)
    V = antiderivative(curve)
    return -T * (V(n / T) - V(Ep / T))


def centring(vol75, poss) -> float:
    """Amount per 75 possessions to add to every player so the volume part nets to zero."""
    vol75, poss = np.asarray(vol75, float), np.asarray(poss, float)
    return float(-75 * np.sum(vol75 * poss / 75) / np.sum(poss))


def unknown_onball_rows(df_stg: pd.DataFrame, ob_sc_plays: pd.Series, has_sc_row: pd.Series,
                        poss: pd.Series, cfg: dict) -> pd.Series:
    """True where a player has no on-ball scoring row and the missing plays look like a data gap."""
    stg = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").copy()
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    stg = stg.set_index("PLAYER_ID")
    pt_cols = [c for c in stg.columns if c.startswith("nba_pt_") and c.endswith("__POSS")]
    used = stg["nba_trad__FGA"] + 0.44 * stg["nba_trad__FTA"] + stg["nba_trad__TOV"]
    unrecorded = (used - stg[pt_cols].sum(axis=1)).reindex(poss.index).fillna(0.0)
    ok = poss > 0
    e_sc = 75 * ob_sc_plays[ok].sum() / poss[ok].sum()          # equal share of on-ball scoring plays
    expected = e_sc * poss.fillna(0.0) / 75
    return ~has_sc_row & (expected >= cfg["MISSING_MIN_EXPECTED"]) & (unrecorded >= expected)


def onball_volume(ob_plays: pd.Series, poss: pd.Series, eligible: pd.Series, cfg: dict) -> tuple[pd.DataFrame, dict]:
    """
    Args:
        ob_plays: on-ball plays (scoring + half-court passing) per player, indexed by PLAYER_ID.
        poss:     offensive possessions per player (NaN or 0 = none).
        eligible: players who get a volume part (appear in a category, rows not unknown).
        cfg:      config dict (OB_VOLUME_CURVE, OB_VOLUME_SHARE).

    Returns (frame indexed like ob_plays with n75, vol75, vol_total; info with E, T, centring).
    vol75 and vol_total are 0 for players who don't get a volume part.
    """
    p = poss.fillna(0.0)
    has_poss = p > 0
    E = 75 * ob_plays[has_poss].sum() / p[has_poss].sum()
    ok = eligible & has_poss
    n75 = (75 * ob_plays / p.where(has_poss)).fillna(0.0)
    raw = pd.Series(volume_part_per75(n75, E, cfg["OB_VOLUME_SHARE"], cfg["OB_VOLUME_CURVE"]), index=ob_plays.index)
    c = centring(raw[ok], p[ok])
    vol75 = (raw + c).where(ok, 0.0)
    out = pd.DataFrame({"n75": n75.where(has_poss), "vol75": vol75, "vol_total": vol75 * p / 75})
    return out, {"E": E, "T": 5 * E, "centring": c, "raw_net_per75": -c, "players": int(ok.sum())}
