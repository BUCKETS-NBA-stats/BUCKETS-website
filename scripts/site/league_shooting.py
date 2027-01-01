"""
scripts/site/league_shooting.py

The league averages the shooting columns' colours are measured from (assets/js/stat-tables.js), shared by
build_site_data.py (site/league-shooting{sfx}.json and the colour scales) and build_peaks.py (spans).

Each FGA and FG% column of a context (Total, On-ball, Space, Crash, Transition) or play type, overall and
from each distance, each context's TS% and FTA, FT%, catch-and-shoot % and playmaking % is coloured green
above average and orange below:
    FG%   his FG% minus the league's in the same column that season: every player's attempts there, each
          player's percentage weighted by his attempts (a percentage left blank for too few shots leaves his
          attempts out). From a two-point distance the data's column is eFG%, the same number
    TS%   the same, each player's TS% weighted by his true shooting attempts (FGA + 0.44 x FTA)
    FGA   his attempts per 75 possessions minus the attempts we expect: his expected plays in the column's
          context (plays - rPlays, the expected plays rPlays and rTS use: an equal share on the ball, by
          position off the ball and in transition) x the league's attempts there per play in that context
          that season. A play type uses its context's plays; Total (all his shots) the Scoring plays
    FTA   the same, with the league's free throw attempts per play
    FT%, catch-and-shoot %, playmaking %   as FG%: his percentage minus the league's, each player's weighted
          by his free throw attempts, his shots from that distance, and his plays in the context
The colour is the same in every unit (per game, per 36 minutes, per 75 possessions).
"""

import pandas as pd

# The context whose plays (and expected plays) a column's attempts are measured against
CONTEXT_OF = {
    "Total": "Scoring", "On-ball": "On-ball", "Off-ball: Space": "Off-ball: Space",
    "Off-ball: Crash": "Off-ball: Crash", "Transition": "Transition",
    "ISO": "On-ball", "PnR ball handler": "On-ball", "Post-up": "On-ball", "Misc": "On-ball",
    "Spot-up": "Off-ball: Space", "Off-screen": "Off-ball: Space", "Handoff": "Off-ball: Space",
    "Pop": "Off-ball: Space", "Cut": "Off-ball: Crash", "Putbacks": "Off-ball: Crash", "Roll": "Off-ball: Crash",
}
TWO_POINT = ("0-3 ft", "3-10 ft", "10-16 ft", "16 ft-3PT")
# (name, FGA column, FG% column): overall, then each distance
PAIRS = [(n, f"{n} FGA", f"{n} FG%") for n in CONTEXT_OF] + [
    (n, f"{n} {d} FGA", f"{n} {d} eFG%") for n in CONTEXT_OF for d in TWO_POINT] + [
    (n, f"{n} 3PT FGA", f"{n} 3PT FG%") for n in CONTEXT_OF]
# Each context's TS% (the stats tables' overall shooting): (name, TS% column, FGA column, FTA column)
TS = [(n, f"{n} TS%", f"{n} FGA", f"{n} FTA") for n in ("Total", "On-ball", "Off-ball: Space", "Off-ball: Crash",
                                                       "Transition")]
# Free throw attempts, measured as FGA is: (name, FTA column)
FTA = [(n, f"{n} FTA") for n in CONTEXT_OF]
# Other percentages, measured as FG% is: (percentage column, what it is out of: a column of season totals, or a
# per-game column, which we multiply by his games)
OTHER_PCTS = [("Total FT%", "Total FTA")] + [
    (f"{n} {d} catch-and-shoot %", f"{n} {d} FGA") for n, *_ in TS for d in ("16 ft-3PT", "3PT")] + [
    (f"{n} playmaking ratio", f"{n} Plays/g") for n in ("On-ball", "Transition")]
VS_FGA = " vs expected"       # his attempts per 75 possessions minus the expected
VS_PCT = " vs league"         # his percentage minus the league's
DIGITS = 6                    # the averages as written (and used: the page reads them as written)


def averages(df: pd.DataFrame) -> dict[str, dict[str, float]]:
    """One season type's rows (full precision, every player) -> {season: {FGA column: the league's attempts per
    play in its context (FTA columns too), percentage column: the league's percentage}}. Columns with no attempts that season (context
    distances before 2013-14) are left out."""
    out = {}
    year = df["Year"].astype(str).str.strip()
    for season, g in df.groupby(year, sort=True):
        games = g["Games"].astype(float)
        plays = {c: float((g[f"{c} Plays/g"].astype(float) * games).sum()) for c in set(CONTEXT_OF.values())}
        avg = {}
        for name, fga, pct in PAIRS:
            if fga not in g:
                continue
            a = g[fga].astype(float)
            total = a.sum(min_count=1)
            if pd.isna(total) or total <= 0:
                continue
            p = plays[CONTEXT_OF[name]]
            if p > 0:
                avg[fga] = round(float(total) / p, DIGITS)
            if pct not in g:
                continue
            v = g[pct].astype(float)
            has = v.notna() & a.notna() & (a > 0)
            if a[has].sum() > 0:
                avg[pct] = round(float((v[has] * a[has]).sum() / a[has].sum()), DIGITS)
        for _, ts, fga, fta in TS:
            if ts not in g or fga not in g or fta not in g:
                continue
            v, w = g[ts].astype(float), g[fga].astype(float) + 0.44 * g[fta].astype(float)
            has = v.notna() & w.notna() & (w > 0)
            if w[has].sum() > 0:
                avg[ts] = round(float((v[has] * w[has]).sum() / w[has].sum()), DIGITS)
        for name, fta in FTA:
            total = g[fta].astype(float).sum(min_count=1) if fta in g else float("nan")
            p = plays[CONTEXT_OF[name]]
            if pd.notna(total) and total > 0 and p > 0:
                avg[fta] = round(float(total) / p, DIGITS)
        for pct, by in OTHER_PCTS:
            if pct not in g or by not in g:
                continue
            v, w = g[pct].astype(float), g[by].astype(float) * (games if by.endswith("/g") else 1)
            has = v.notna() & w.notna() & (w > 0)
            if w[has].sum() > 0:
                avg[pct] = round(float((v[has] * w[has]).sum() / w[has].sum()), DIGITS)
        out[season] = avg
    return out


def gaps(df: pd.DataFrame, avg: dict[str, dict[str, float]]) -> pd.DataFrame:
    """Each row's gaps from average (VS_FGA, VS_PCT columns), as the page works them out from the numbers in
    df: FGA (or FTA) / Possessions x 75 - ({context} Plays/75 - {context} rPlays/75) x attempts per play; FG%
    (or another percentage) - the league's. Blank where either side is."""
    year = df["Year"].astype(str).str.strip()
    poss = df["Possessions"].astype(float)
    out = {}
    for name, fga in [(n, a) for n, a, _ in PAIRS] + FTA:
        if fga in df:
            ctx = CONTEXT_OF[name]
            per_play = year.map(lambda s: avg.get(s, {}).get(fga)).astype(float)
            expected = (df[f"{ctx} Plays/75"].astype(float) - df[f"{ctx} rPlays/75"].astype(float)) * per_play
            out[fga + VS_FGA] = df[fga].astype(float) / poss.where(poss > 0) * 75 - expected
    for pct in [p for _, _, p in PAIRS] + [ts for _, ts, _, _ in TS] + [p for p, _ in OTHER_PCTS]:
        if pct in df:
            out[pct + VS_PCT] = df[pct].astype(float) - year.map(lambda s: avg.get(s, {}).get(pct)).astype(float)
    return pd.DataFrame(out, index=df.index)
