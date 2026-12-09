"""
scripts/stage/shot_distances.py

Each player's attempts and makes by distance zone, from NBA.com (docs/filling_every_cell_plan.md, 3a).

Zones: under 3 ft, 3 to under 10, 10 to under 16, 16 ft to the three-point line, threes (ZONE_KEYS, the same
order as shot_zones.ZONES).

Distance, as Basketball-Reference measures it:
    before CHART_UNTIL (through 2019-20): NBA.com's shot chart (nba_shot_chart.py), from each shot's spot,
        joined on game and event number. The older play-by-play rounds distance to the nearest foot, so a
        "3 ft" shot could fall on either side of the 3-foot line. The live play-by-play, which 2019-20 has
        for most games, measures from a point about half a foot further back than the chart; Basketball-
        Reference's 2019-20 zones follow the chart, so we use it for every 2019-20 shot.
    from CHART_UNTIL on: the live play-by-play (to a tenth of a foot), as Basketball-Reference does.
A shot the chart doesn't have keeps the play-by-play distance.

Used by build_stage_season.py (nba_zone__ columns).
"""

import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.shot_zones import ZONE_KEYS, DESC_ROWS, description_row  # noqa: E402
ZONE_EDGES = (3.0, 10.0, 16.0)          # feet: under 3, under 10, under 16, then out to the three-point line
CHART_UNTIL = "2020-21"                 # first season measured by the live play-by-play


def zone_index(distance: pd.Series, three: pd.Series) -> np.ndarray:
    """0-4 into ZONE_KEYS."""
    d = distance.to_numpy(float)
    z = np.select([d < ZONE_EDGES[0], d < ZONE_EDGES[1], d < ZONE_EDGES[2]], [0, 1, 2], default=3)
    return np.where(three.to_numpy(bool), 4, z)


def exact_distance(shots: pd.DataFrame, chart: pd.DataFrame | None, season: str) -> tuple[pd.Series, pd.Series]:
    """Shot distance in feet (the shot chart's before CHART_UNTIL, where it has the shot), and which rows
    took the chart's."""
    dist = pd.to_numeric(shots["shot_distance"], errors="coerce")
    if chart is None or chart.empty or season >= CHART_UNTIL:
        return dist, pd.Series(False, index=shots.index)
    c = chart.drop_duplicates(["game_id", "event_num"]).set_index(["game_id", "event_num"])
    c = c["distance"]
    key = pd.MultiIndex.from_arrays([shots["game_id"].astype(str), shots["event_num"].astype("int64")])
    from_chart = pd.Series(c.reindex(key).to_numpy(), index=shots.index)
    use = from_chart.notna()
    return dist.where(~use, from_chart), use


def player_zones(shots: pd.DataFrame, chart: pd.DataFrame | None, season: str) -> tuple[pd.DataFrame, dict]:
    """
    Per shooter (PLAYER_ID): FGA_{z}, FGM_{z} for z in ZONE_KEYS, and his described shots by row of
    shot_zones.DESCRIPTION_RULES and zone, D{row}_{z}_A (attempts) and D{row}_{z}_M (makes). Also returns
    how many shots took the chart's distance in seasons that use it.
    """
    s = shots.copy()
    s["dist"], used = exact_distance(s, chart, season)
    s["zone"] = zone_index(s["dist"].fillna(0.0), s["three"])
    s["PLAYER_ID"] = s["shooter_id"].astype("int64")
    fga = s.pivot_table(index="PLAYER_ID", columns="zone", values="made", aggfunc="size", fill_value=0)
    fgm = s.pivot_table(index="PLAYER_ID", columns="zone", values="made", aggfunc="sum", fill_value=0)
    out = pd.DataFrame(index=fga.index)
    for i, k in enumerate(ZONE_KEYS):
        out[f"FGA_{k}"] = fga.get(i, 0).astype(float)
        out[f"FGM_{k}"] = fgm.get(i, 0).astype(float)
    s["row"] = description_row(s["sub_type"].fillna("") + " " + s["descriptor"].fillna(""), s["qualifiers"], season)
    g = s[s["row"] > 0].groupby(["PLAYER_ID", "row", "zone"])["made"].agg(A="size", M="sum")
    for stat in ("A", "M"):
        t = g[stat].unstack(["row", "zone"])
        for r in DESC_ROWS:
            for i, k in enumerate(ZONE_KEYS):
                col = t[(r, i)] if (r, i) in t.columns else pd.Series(0.0, index=t.index)
                out[f"D{r}_{k}_{stat}"] = col.reindex(out.index).fillna(0.0).astype(float)
    info = {"chart_seasons_shots": int(len(s)) if season < CHART_UNTIL else 0, "from_chart": int(used.sum())}
    return out, info
