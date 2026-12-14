"""
scripts/calculate/volume_baseline.py

Expected plays per player for the off-ball play types, putbacks and transition, used by
build_season.py to set each player's baseline:

    PC = n·(p − b),   b = avg − s·(avg − HC)·(n − E)/n

n = his plays, p = his points per play, avg = the play type's league average, HC = a league
half-court possession, s = his share of the volume (config VOLUME_SHARE), E = expected plays.
Equivalently PC = n·(p − avg) + s·(avg − HC)·(n − E): each play above E earns s·(avg − HC), each
play below costs it, and a player at E with average efficiency gets 0.

Expected plays E, per player and play type:
    ratio = cubic in his Basketball-Reference position index (config EXP_VOLUME_COEFS),
            floored at EXP_RATIO_FLOOR; 1.0 when he has no position index
    E     = ratio x possessions, rescaled per play type so the season's expected plays add up to its
            actual plays. The volume part of PC then adds to zero.

Every player has plays in every play type: NBA.com's rows, kept or filled so his play types add up
to his box score (scripts/stage/fill_playtypes.py). Players covered: everyone with plays here.
"""

import os

import numpy as np
import pandas as pd

VOLUME_KEYS = ["spotup", "offscreen", "handoff", "prrollman", "cut", "offrebound", "transition"]
OFFBALL_KEYS = [k for k in VOLUME_KEYS if k != "transition"]


def load_positions(path: str) -> pd.Series:
    """Basketball-Reference position index by PLAYER_ID (the combined row for traded players)."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing position file: {path}. Run scripts/ingest/bbref_positions.py first.")
    pos = pd.read_parquet(path, columns=["PLAYER_ID", "position_index", "is_total"])
    pos = pos[pos["is_total"] & pos["PLAYER_ID"].notna() & pos["position_index"].notna()]
    pos["PLAYER_ID"] = pos["PLAYER_ID"].astype("int64")
    return pos.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["position_index"]


def expected_plays(df_stg: pd.DataFrame, plays: dict[str, pd.Series], positions: pd.Series,
                   cfg: dict) -> pd.DataFrame:
    """
    Args:
        df_stg:    staging frame (PLAYER_ID, pbp__OffPoss).
        plays:     per key in VOLUME_KEYS, a Series of plays indexed by PLAYER_ID (scoring plays;
                   transition: scoring + playmaking plays).
        positions: position index by PLAYER_ID (load_positions).
        cfg:       config dict.

    Returns one row per player x key: PLAYER_ID, key, plays, expected (E), position_index.
    """
    stg = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").copy()
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    stg = stg.set_index("PLAYER_ID")

    players = sorted(set().union(*[set(s.index.astype("int64")) for s in plays.values()]))
    p = pd.DataFrame(index=pd.Index(players, name="PLAYER_ID"))
    p["poss"] = stg["pbp__OffPoss"].reindex(p.index).fillna(0.0)
    p["position_index"] = positions.reindex(p.index)

    rows = []
    for k in VOLUME_KEYS:
        s = plays[k].copy()
        s.index = s.index.astype("int64")
        r = p.copy()
        r["key"] = k
        r["plays"] = s.reindex(p.index).fillna(0.0)
        f = np.poly1d(cfg["EXP_VOLUME_COEFS"][k])
        ratio = np.clip(f(r["position_index"].to_numpy()), cfg["EXP_RATIO_FLOOR"], None)
        r["ratio"] = np.where(r["position_index"].notna(), ratio, 1.0)
        rows.append(r.reset_index())
    g = pd.concat(rows, ignore_index=True)

    raw = g["ratio"] * g["poss"]
    tot_raw = raw.groupby(g["key"]).transform("sum")
    tot_n = g["plays"].groupby(g["key"]).transform("sum")
    g["expected"] = (raw * tot_n / tot_raw.where(tot_raw > 0)).fillna(0.0)
    return g[["PLAYER_ID", "key", "plays", "expected", "position_index"]]


def expected_one(df_stg: pd.DataFrame, plays: pd.Series, positions: pd.Series, cfg: dict, key: str) -> pd.Series:
    """Expected plays for one key of EXP_VOLUME_COEFS (e.g. connective passing), as expected_plays():
    position ratio x possessions, rescaled so the season's expected plays add up to its actual plays."""
    stg = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").copy()
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    stg = stg.set_index("PLAYER_ID")
    s = plays.copy()
    s.index = s.index.astype("int64")
    poss = stg["pbp__OffPoss"].reindex(s.index).fillna(0.0)
    pos = positions.reindex(s.index)
    ratio = np.clip(np.poly1d(cfg["EXP_VOLUME_COEFS"][key])(pos.to_numpy(float)), cfg["EXP_RATIO_FLOOR"], None)
    ratio = np.where(pos.notna(), ratio, 1.0)
    raw = pd.Series(ratio, index=s.index) * poss
    return (raw * s.sum() / raw.sum()).fillna(0.0) if raw.sum() > 0 else raw * 0.0
