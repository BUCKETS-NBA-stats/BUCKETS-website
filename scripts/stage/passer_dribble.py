"""
scripts/stage/passer_dribble.py

Each passer's assisted points in the play-by-play, all and on shots within one dribble, with the arena's
scorekeepers taken out.

A shot whose description has a dribble word (DRIBBLE_WORDS, config.py) counts as after a dribble. Each
arena's scorekeepers write those words more or less often, so before comparing passers we estimate an
arena effect for each season:

    dribble points expected for shooting team t in arena a = his points x D x team_t x arena_a

D is the league's share of assisted points after a dribble word. Every team plays in every arena, so the
arena effect (how often its scorekeepers write a dribble word) can be told apart from each team's style.
Both are fitted by matching the totals of each team and each arena in turn (ARENA_ITERS rounds); arena
effects average 1 over the league's assisted points. Games with no home team (neutral sites) form one
group; the 2019-20 restart in Orlando forms another.

A passer's dribble share at an average arena = his dribble points / SUM over his assisted makes of
points x arena effect; his points within one dribble = his points x (1 - that share).

Used by build_stage_season.py (pbp_ast__ columns) and scripts/analysis/passer_dribble_share.py.
"""

import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import has_dribble_move  # noqa: E402

ARENA_ITERS = 200
NEUTRAL = -1                       # games with no home team
BUBBLE = -2                        # 2019-20 games from July 2020 on (Orlando)
BUBBLE_FROM = "2020-07-01"


def assisted_makes(shots: pd.DataFrame, games: pd.DataFrame | None) -> pd.DataFrame:
    """Assisted makes with pts, drib (points if after a dribble word), passer, shooting team and arena."""
    a = shots[(shots["made"] == 1) & shots["assist_id"].notna()].copy()
    a["pts"] = np.where(a["three"], 3.0, 2.0)
    text = a["sub_type"].fillna("") + " " + a["descriptor"].fillna("")
    a["drib"] = np.where(has_dribble_move(text), a["pts"], 0.0)
    a["PLAYER_ID"] = a["assist_id"].astype("int64")
    a["team"] = pd.to_numeric(a["team_id"], errors="coerce").fillna(0).astype("int64")
    if games is None or games.empty:
        a["arena"] = NEUTRAL
        return a
    g = games.set_index("game_id")
    arena = g["home_team_id"].astype("Float64").fillna(NEUTRAL).astype("int64")
    restart = (pd.to_datetime(g["game_date"]) >= BUBBLE_FROM) & g.index.astype(str).str.startswith("00219")
    arena[restart.to_numpy()] = BUBBLE
    a["arena"] = a["game_id"].astype(str).map(arena).fillna(NEUTRAL).astype("int64")
    return a


def arena_effects(a: pd.DataFrame) -> pd.Series:
    """Arena effect on the share of assisted points after a dribble word, by arena (average 1)."""
    t = a.groupby(["team", "arena"])[["pts", "drib"]].sum().reset_index()
    if t["drib"].sum() <= 0:
        return pd.Series(1.0, index=sorted(a["arena"].unique()))
    D = t["drib"].sum() / t["pts"].sum()
    team = pd.Series(1.0, index=t["team"].unique())
    arena = pd.Series(1.0, index=t["arena"].unique())
    for _ in range(ARENA_ITERS):
        e = t["pts"] * D * t["arena"].map(arena)
        team = t["drib"].groupby(t["team"]).sum() / e.groupby(t["team"]).sum().clip(lower=1e-9)
        e = t["pts"] * D * t["team"].map(team)
        arena = t["drib"].groupby(t["arena"]).sum() / e.groupby(t["arena"]).sum().clip(lower=1e-9)
    w = t.groupby("arena")["pts"].sum()
    return arena / (arena * w).sum() * w.sum()


def passer_counts(shots: pd.DataFrame, games: pd.DataFrame | None) -> tuple[pd.DataFrame, pd.Series]:
    """
    Per passer (PLAYER_ID): pts (assisted points), plain (on shots without a dribble word) and plain_adj
    (within one dribble at an average arena). Also returns the arena effects.
    """
    a = assisted_makes(shots, games)
    eff = arena_effects(a)
    a["exp"] = a["pts"] * a["arena"].map(eff).fillna(1.0)
    p = a.groupby("PLAYER_ID")[["pts", "drib", "exp"]].sum()
    share = (p["drib"] / p["exp"].clip(lower=1e-9)).clip(0.0, 1.0)
    out = pd.DataFrame({"pts": p["pts"], "plain": p["pts"] - p["drib"], "plain_adj": p["pts"] * (1.0 - share)})
    return out, eff
