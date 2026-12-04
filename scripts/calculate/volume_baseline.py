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
    ratio    = cubic in his Basketball-Reference position index (config EXP_VOLUME_COEFS),
               floored at EXP_RATIO_FLOOR; 1.0 when he has no position index
    coverage = share of his used possessions (FGA + 0.44 FTA + TOV) that NBA.com records in the
               11 play types, relative to the season's median (players with Poss >= COVERAGE_MIN_POSS),
               capped at 1. Expected plays only count possessions the play-type data records.
    E        = ratio x possessions x coverage, rescaled per play type so the season's expected
               plays add up to its actual plays. The volume part of PC then adds to zero.

Missing rows. NBA.com drops a player's row for a play type under 10 possessions, so a missing row
counts as zero plays and he takes the deduction for E. The row is treated as unknown instead (no
expected plays, no deduction) when E >= MISSING_MIN_EXPECTED and his unrecorded possessions (used
possessions minus those in his play-type rows) are at least E: then the plays probably happened
and NBA.com lost the row.

Players covered: everyone with at least one row in these seven play types.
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
        df_stg:    staging frame (PLAYER_ID, pbp__OffPoss, nba_trad__FGA/FTA/TOV, nba_pt_*__POSS).
        plays:     per key in VOLUME_KEYS, a Series of plays indexed by PLAYER_ID for players who have a
                   row (scoring plays; transition: scoring + playmaking plays).
        positions: position index by PLAYER_ID (load_positions).
        cfg:       config dict.

    Returns one row per player x key for every player with a row in any of the seven play types:
        PLAYER_ID, key, plays, added (no NBA.com row: zero plays), unknown (missing row treated as a
        data gap), expected (E; 0 when unknown), position_index, coverage, unrecorded
    """
    stg = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").copy()
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    stg = stg.set_index("PLAYER_ID")
    pt_cols = [c for c in stg.columns if c.startswith("nba_pt_") and c.endswith("__POSS")]
    used = stg["nba_trad__FGA"] + 0.44 * stg["nba_trad__FTA"] + stg["nba_trad__TOV"]
    recorded = stg[pt_cols].sum(axis=1, min_count=1)

    players = sorted(set().union(*[set(s.index.astype("int64")) for s in plays.values()]))
    p = pd.DataFrame(index=pd.Index(players, name="PLAYER_ID"))
    p["poss"] = stg["pbp__OffPoss"].reindex(p.index).fillna(0.0)
    p["position_index"] = positions.reindex(p.index)
    p["unrecorded"] = (used - stg[pt_cols].sum(axis=1)).reindex(p.index).fillna(0.0)
    cov_raw = (recorded / used.where(used > 0)).reindex(p.index)
    qual = cov_raw[(p["poss"] >= cfg["COVERAGE_MIN_POSS"]) & cov_raw.notna()]
    if len(qual) < cfg["COVERAGE_MIN_PLAYERS"]:
        qual = cov_raw[(p["poss"] > 0) & cov_raw.notna()]
    med = qual.median() if len(qual) else np.nan
    p["coverage"] = (cov_raw / med).clip(upper=1.0).fillna(1.0)

    rows = []
    for k in VOLUME_KEYS:
        s = plays[k].copy()
        s.index = s.index.astype("int64")
        r = p.copy()
        r["key"] = k
        r["plays"] = s.reindex(p.index)
        r["added"] = r["plays"].isna()
        r["plays"] = r["plays"].fillna(0.0)
        f = np.poly1d(cfg["EXP_VOLUME_COEFS"][k])
        ratio = np.clip(f(r["position_index"].to_numpy()), cfg["EXP_RATIO_FLOOR"], None)
        r["ratio"] = np.where(r["position_index"].notna(), ratio, 1.0)
        rows.append(r.reset_index())
    g = pd.concat(rows, ignore_index=True)

    def scaled(weight: pd.Series) -> pd.Series:
        raw = g["ratio"] * g["poss"] * weight
        tot_raw = raw.groupby(g["key"]).transform("sum")
        tot_n = g["plays"].groupby(g["key"]).transform("sum")
        return (raw * tot_n / tot_raw.where(tot_raw > 0)).fillna(0.0)

    first = scaled(g["coverage"])
    g["unknown"] = g["added"] & (first >= cfg["MISSING_MIN_EXPECTED"]) & (g["unrecorded"] >= first)
    g["expected"] = scaled(g["coverage"] * (~g["unknown"]).astype(float))
    return g[["PLAYER_ID", "key", "plays", "added", "unknown", "expected",
              "position_index", "coverage", "unrecorded"]]


def zero_play_rows(vol: pd.DataFrame, key: str, names: pd.Series) -> pd.DataFrame:
    """Phase-1a-shaped rows (all zeros) for players with no NBA.com row for this play type that
    count as zero plays (not unknown)."""
    z = vol[(vol["key"] == key) & vol["added"] & ~vol["unknown"]][["PLAYER_ID"]].copy()
    z["Player"] = z["PLAYER_ID"].map(names)
    for c in ("poss", "pts", "tov_total", "scoring_tovs", "scoring_plays"):
        z[c] = 0.0
    return z.reset_index(drop=True)
