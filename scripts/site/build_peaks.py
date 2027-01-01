"""
scripts/site/build_peaks.py

Writes assets/data/all-time-peaks.csv for the All-time peaks page (and, from the title baseline's combined CSV,
all-time-peaks-title.csv: --input assets/data/league-table-combined-title.csv --output
assets/data/all-time-peaks-title.csv): for each season type and each span
the page's Span menu offers, one row per player with his best span of seasons and the League table's
Overall stats over those seasons. Worked out here from the full-precision combined CSV, so the page
only shows it.

    python scripts/site/build_peaks.py

Which seasons count: those with the League table's minimum of possessions (1,000 in the regular
season, 300 in the playoffs).

Spans:
    top-N      his N best seasons by Total rPC/g, whenever they came (N = 1, 3, 5, 7)
    stretch-N  N seasons in a row (N = 3, 5, 7); we take the one with the best Total rPC/g. One year
               may fall between them, so a stretch covers N or N + 1 years: in the regular season a
               season that doesn't count, in the playoffs a year he played 2 playoff games or fewer
               (or none). A playoff run of 3+ games that doesn't count ends a stretch.
A player with fewer than N seasons that count (or no such stretch) has no row for that span. A span's
seasons are always picked by Total rPC/g, whichever view the page shows.

How a span's seasons are summed up, in both season types: his totals over those seasons, so each
season counts by how much he played in it.
    /g columns       each season weighted by its games (= all his rPC divided by all his games)
    creation usage   weighted by possessions (= all his plays divided by all his possessions)
    rORTG, rTOV      weighted by plays
    rTS              weighted by shots (scoring plays less scoring turnovers)
    rPE              weighted by passes (playmaking plays less bad passes)
    Ceiling factor   weighted by possessions, regular season only (from the title baseline's combined
                     CSV, --title-input). The Ceiling factor is a straight line in a season's Total rPC/75
                     against each baseline, so this is the span's own Ceiling factor: the same formula on
                     his rPC per 75 possessions over the span (every season that counts has 1,000+ possessions)
The contexts' rPC/g add up to Total rPC/g, and rORTG is 100 x Total rPC/g / plays per game. rTS and
rPE are close to, not exactly, what we'd get from his pooled shots and passes: the season values
divide by the larger of his shots and his share of shots (docs/calculation_spec.md, "What drives
rPC"), and only his own shots are published. A season with no rPE (too few passes) is left out of it.

The page's other views (On-ball, Space, Crash, Connect, Transition, Scoring, Playmaking, Volume) for the
spans in VIEW_SPANS (VIEW_STATS; blank for the other spans), summed up the same way within each context:
    rORTG, rTOV, playmaking %  weighted by the context's plays
    rTS                        by the context's shots: Space and Crash, plays less turnovers; On-ball and
                               Transition, plays less playmaking plays (their turnovers aren't split
                               between scoring and passing)
    rPE                        by the context's passes: Connect, plays less turnovers (bad passes); On-ball
                               and Transition, playmaking plays
    Plays/g                    by games
and the shooting columns at the end of the On-ball, Space, Crash, Transition and Scoring views (SHOOT_SUMS,
SHOOT_PCTS; the page shows FGA and FTA per game from the span's Games):
    FGA, FTA, Games            his totals over the span
    TS%, FG%, FT%,             weighted by the attempts they're out of (TS% by true shooting attempts,
    catch-and-shoot            FGA + 0.44 x FTA; FG% from a distance by its FGA, catch-and-shoot % by the
                               FGA from its distance, FT% by FTA). A season that
                               leaves one blank (too few shots) is left out of it
    from 2013-14 (TRACKED)     distances by context, 3P% by context and catch-and-shoot %: from the span's
                               seasons from 2013-14 on (blank if none). Their FGA is his FGA per game over
                               those seasons times the span's games, so the page's per game is his rate in
                               those seasons
    gaps from average          for the colours (league_shooting.py), over the same seasons: each FGA and FTA column's
                               "{column} vs expected" = (his attempts - the attempts we expect) per 75 of his
                               possessions, each season's expected attempts his expected plays (plays - rPlays)
                               x that season's league attempts per play; each FG% column's "{column} vs league" =
                               his percentage minus the league's (TS% overall, FG% from each distance, FT%,
                               catch-and-shoot %, and On-ball and Transition playmaking %), each
                               season's gap weighted by the attempts it's out of

Columns (one row per season type, span and player):
    Season type         RS or Playoffs
    Span                top-1 .. top-7, stretch-3 .. stretch-7
    Player
    Seasons             the span's seasons, separated by spaces: best first (top-N) or in order (stretch-N)
    Estimated shares    each of those seasons' "Estimated play-type share", in the same order (for the
                        mark on partly estimated seasons)
    then the stats, named as in the combined CSV (STATS, then VIEW_STATS), the shooting columns and
    their gaps from average (GAPS)
Rows are sorted by season type, span and player. Numbers are rounded the way the page shows them
(build_site_csv.py).
"""

import argparse
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site_csv import digits, round_like_page  # noqa: E402
import league_shooting as ls  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
VALUE = "Total rPC/g"
CF = "Ceiling factor"
EST = "Estimated play-type share"
MIN_POSS = {"RS": 1000, "Playoffs": 300}        # as the League table (build_site_data.SEASON_TYPES)
TOP_N = (1, 3, 5, 7)
SKIP_MAX_GAMES = 2      # playoffs: a stretch may skip a year he played this many playoff games or fewer
STRETCH_N = (3, 5, 7)
# The League table's Overall stats (VIEWS.overall in assets/js/stat-tables.js), each with what a season's
# value is weighted by
STATS = {
    VALUE: "games",
    "Total creation usage": "possessions",
    "Total rORTG": "plays",
    "Total rPlays/g": "games",
    "Total rTS": "shots",
    "Total rPE": "passes",
    "Total rTOV": "plays",
    "On-ball rPC/g": "games",
    "Off-ball: Space rPC/g": "games",
    "Off-ball: Crash rPC/g": "games",
    "Off-ball: Connect rPC/g": "games",
    "Transition rPC/g": "games",
    "Ceiling factor": "possessions",
}
SPANS = [f"top-{n}" for n in TOP_N] + [f"stretch-{n}" for n in STRETCH_N]
PLAYS = ["Total Plays/g", "Scoring Plays/g", "Scoring Turnovers/g", "Playmaking Plays/g", "Playmaking Turnovers/g"]

# The page's other views (VIEWS in assets/js/stat-tables.js), for these spans only
VIEW_SPANS = ("top-1", *(f"stretch-{n}" for n in STRETCH_N))
CONTEXTS = ("On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect", "Transition", "Scoring", "Playmaking")


def _context(ctx: str, ts: bool, pe: bool) -> dict:
    """A context's value (rPC/g, creation usage, rORTG) and drivers (rPlays/g, rTS, rPE, rTOV)."""
    out = {f"{ctx} rPC/g": "games", f"{ctx} creation usage": "possessions", f"{ctx} rORTG": f"{ctx} plays",
           f"{ctx} rPlays/g": "games", f"{ctx} rTOV": f"{ctx} plays"}
    if ts:
        out[f"{ctx} rTS"] = f"{ctx} shots"
    if pe:
        out[f"{ctx} rPE"] = f"{ctx} passes"
    return out


VIEW_STATS = {
    **_context("On-ball", True, True),
    "On-ball Scoring rPC/g": "games", "On-ball Playmaking rPC/g": "games", "On-ball playmaking ratio": "On-ball plays",
    **_context("Off-ball: Space", True, False),
    **_context("Off-ball: Crash", True, False),
    **_context("Off-ball: Connect", False, True),
    **_context("Transition", True, True),
    "Transition Scoring rPC/g": "games", "Transition Playmaking rPC/g": "games",
    "Transition playmaking ratio": "Transition plays",
    **_context("Scoring", False, False),
    **_context("Playmaking", False, False),
    **{f"{c} Plays/g": "games" for c in ("Total", *CONTEXTS)},
}
VIEW_STATS = {k: v for k, v in VIEW_STATS.items() if k not in STATS}
WEIGHTS = {**STATS, **VIEW_STATS}
# Shooting columns (assets/js/stat-tables.js, shootingBlock): totals, and percentages with the attempts
# they're out of. Distance FG% is eFG% for the two-point distances (the master's), 3P% the shot chart's
SHOOT_CONTEXTS = ("Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Transition")
DISTANCES = ("0-3 ft", "3-10 ft", "10-16 ft", "16 ft-3PT")
SHOOT_SUMS = ["Games"] + [f"{c} {k}" for c in SHOOT_CONTEXTS
                          for k in ("FGA", "FTA", *(f"{d} FGA" for d in (*DISTANCES, "3PT")))]
SHOOT_PCTS = {"Total FT%": "Total FTA"}
for _c in SHOOT_CONTEXTS:
    SHOOT_PCTS[f"{_c} TS%"] = f"{_c} TSA"          # true shooting attempts: FGA + 0.44 x FTA (add_tsa)
    for _d in DISTANCES:
        SHOOT_PCTS[f"{_c} {_d} eFG%"] = f"{_c} {_d} FGA"
    SHOOT_PCTS[f"{_c} 3PT FG%"] = f"{_c} 3PT FGA"
    SHOOT_PCTS[f"{_c} 16 ft-3PT catch-and-shoot %"] = f"{_c} 16 ft-3PT FGA"
    SHOOT_PCTS[f"{_c} 3PT catch-and-shoot %"] = f"{_c} 3PT FGA"
TRACKED_FROM = 2014                     # 2013-14 (end year): camera tracking
TRACKED = {k for k in [*SHOOT_SUMS, *SHOOT_PCTS] if "catch-and-shoot" in k or (
    not k.startswith("Total") and any(f" {d} " in k for d in (*DISTANCES, "3PT")))}
IN_MASTER = (" eFG%", " TS%")           # the combined CSV's columns; the rest are the shot chart's
SHOOT_CHART = [c for c in dict.fromkeys([*SHOOT_SUMS, *SHOOT_PCTS]) if c != "Games" and not c.endswith(IN_MASTER)]
# Gaps from average for the colours, for the contexts above: each FGA column's (name, FGA column), and each
# percentage's (percentage, what it's weighted by): FG% from each distance, TS% overall, FT%, catch-and-shoot %
# and playmaking % (by the context's plays, add_weights). FTA with FGA
GAP_FGA = [(n, fga) for n, fga in [(n, a) for n, a, _ in ls.PAIRS] + ls.FTA if n in SHOOT_CONTEXTS]
GAP_PCTS = [(pct, fga) for n, fga, pct in ls.PAIRS if n in SHOOT_CONTEXTS and pct != f"{n} FG%"] + [
    (ts, f"{n} TSA") for n, ts, _, _ in ls.TS] + [
    (pct, by.replace(" Plays/g", " plays")) for pct, by in ls.OTHER_PCTS]
GAPS = [fga + ls.VS_FGA for _, fga in GAP_FGA] + [pct + ls.VS_PCT for pct, _ in GAP_PCTS]
GAP_DIGITS = 2

VIEW_INPUTS = [f"{c} Turnovers/g" for c in ("Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect")] + [
    "On-ball Playmaking Plays/g", "Transition Playmaking Plays/g"]


def add_weights(seasons: pd.DataFrame) -> pd.DataFrame:
    """Season totals the stats are weighted by."""
    g = seasons["Games"]
    col = lambda c: seasons[c].fillna(0)  # noqa: E731
    ctx = {f"{c} plays": col(f"{c} Plays/g") * g for c in CONTEXTS}
    for c in ("Off-ball: Space", "Off-ball: Crash"):
        ctx[f"{c} shots"] = (col(f"{c} Plays/g") - col(f"{c} Turnovers/g")) * g
    ctx["Off-ball: Connect passes"] = (col("Off-ball: Connect Plays/g") - col("Off-ball: Connect Turnovers/g")) * g
    for c in ("On-ball", "Transition"):
        ctx[f"{c} shots"] = (col(f"{c} Plays/g") - col(f"{c} Playmaking Plays/g")) * g
        ctx[f"{c} passes"] = col(f"{c} Playmaking Plays/g") * g
    return seasons.assign(
        games=g,
        possessions=seasons["Possessions"],
        plays=seasons["Total Plays/g"] * g,
        shots=(seasons["Scoring Plays/g"] - seasons["Scoring Turnovers/g"]) * g,
        passes=(seasons["Playmaking Plays/g"] - seasons["Playmaking Turnovers/g"]) * g,
        **ctx)


def span_value(seasons: pd.DataFrame, stat: str = VALUE) -> float | None:
    """The stat over the span: the seasons' values, each weighted as in STATS. Blank seasons are left
    out; None if every season is blank."""
    v = seasons[stat].to_numpy(float)
    has = ~np.isnan(v)
    weight = seasons[WEIGHTS[stat]].to_numpy(float)[has]
    if not weight.sum() > 0:
        return None
    return float((v[has] * weight).sum() / weight.sum())


def add_tsa(seasons: pd.DataFrame) -> pd.DataFrame:
    """Each context's true shooting attempts ("{context} TSA" = FGA + 0.44 x FTA), what its TS% is out of."""
    return seasons.assign(**{f"{n} TSA": seasons[fga] + 0.44 * seasons[fta] for n, _, fga, fta in ls.TS})


def add_expected(seasons: pd.DataFrame, avg: dict) -> pd.DataFrame:
    """Each season's expected attempts in each GAP_FGA column ("{column} expected": expected plays x the
    league's attempts per play) and each GAP_PCTS percentage minus the league's ("{column} gap")."""
    year = seasons["Year"]
    extra = {}
    for name, fga in GAP_FGA:
        ctx = ls.CONTEXT_OF[name]
        per_play = year.map(lambda y: avg.get(y, {}).get(fga)).astype(float)
        extra[fga + " expected"] = (seasons[f"{ctx} Plays/g"] - seasons[f"{ctx} rPlays/g"]) * seasons["Games"] * per_play
    for pct, _ in GAP_PCTS:
        extra[pct + " gap"] = seasons[pct] - year.map(lambda y: avg.get(y, {}).get(pct)).astype(float)
    return seasons.assign(**extra)


def span_gaps(seasons: pd.DataFrame) -> dict:
    """The gaps from average over the span (TRACKED columns from its seasons from 2013-14 on)."""
    later = (seasons["yr"] >= TRACKED_FROM).to_numpy()
    poss = seasons["Possessions"].to_numpy(float)
    out = {}
    for _, fga in GAP_FGA:
        use = later if fga in TRACKED else np.ones(len(seasons), bool)
        a, e = seasons[fga].to_numpy(float)[use], seasons[fga + " expected"].to_numpy(float)[use]
        ok = len(a) and not np.isnan(a).any() and not np.isnan(e).any() and poss[use].sum() > 0
        out[fga + ls.VS_FGA] = float((a.sum() - e.sum()) / poss[use].sum() * 75) if ok else None
    for pct, by in GAP_PCTS:
        g, w = seasons[pct + " gap"].to_numpy(float), seasons[by].to_numpy(float)
        has = ~np.isnan(g) & ~np.isnan(w) & (later if pct in TRACKED else True)
        out[pct + ls.VS_PCT] = float((g[has] * w[has]).sum() / w[has].sum()) if w[has].sum() > 0 else None
    return out


def span_shooting(seasons: pd.DataFrame) -> dict:
    """The shooting columns over the span (SHOOT_SUMS totals, SHOOT_PCTS weighted by their attempts; TRACKED
    ones from its seasons from 2013-14 on, their totals scaled to the span's games)."""
    later = (seasons["yr"] >= TRACKED_FROM).to_numpy()
    games = seasons["Games"].to_numpy(float)
    out = {}
    for k in SHOOT_SUMS:
        v = seasons[k].to_numpy(float)
        if k in TRACKED:
            v, scale = v[later], games.sum() / games[later].sum() if later.any() else np.nan
        else:
            scale = 1.0
        out[k] = None if not len(v) or np.isnan(v).any() or np.isnan(scale) else float(v.sum() * scale)
    for k, by in SHOOT_PCTS.items():
        v, w = seasons[k].to_numpy(float), seasons[by].to_numpy(float)
        has = ~np.isnan(v) & ~np.isnan(w) & (later if k in TRACKED else True)
        out[k] = float((v[has] * w[has]).sum() / w[has].sum()) if w[has].sum() > 0 else None
    return out


def best_spans(seasons: pd.DataFrame, kind: str, games_by_yr: dict) -> dict:
    """One player's seasons that count (in year order) -> {span: the span's seasons}, his best of each.
    games_by_yr: his games in each year of this season type, counting or not."""
    out = {}
    by_value = seasons.sort_values(VALUE, ascending=False, kind="mergesort")
    for n in TOP_N:
        if len(seasons) >= n:
            out[f"top-{n}"] = by_value.head(n)
    for n in STRETCH_N:
        best = None
        for i in range(len(seasons) - n + 1):
            w = seasons.iloc[i:i + n]
            if w["yr"].iloc[-1] - w["yr"].iloc[0] > n:      # more than one year between them missing
                continue
            skipped = set(range(w["yr"].iloc[0], w["yr"].iloc[-1] + 1)) - set(w["yr"])
            if kind == "Playoffs" and any(games_by_yr.get(y, 0) > SKIP_MAX_GAMES for y in skipped):
                continue
            if best is None or span_value(w) > span_value(best):
                best = w
        if best is not None:
            out[f"stretch-{n}"] = best
    return out


def peaks(master: pd.DataFrame) -> pd.DataFrame:
    """master: the combined CSV's columns read here, with the shot chart's SHOOT_CHART columns."""
    rows = []
    for kind in ("RS", "Playoffs"):
        every = master[(master["Season type"] == kind) & master["Player"].notna()].copy()
        every["Year"] = every["Year"].str.strip()
        every["yr"] = every["Year"].str[:4].astype(int) + 1
        every = add_expected(add_tsa(every), ls.averages(every))      # the league's averages over every player
        games = {pl: dict(zip(g["yr"], g["Games"])) for pl, g in every.groupby("Player")}
        m = add_weights(every[every[VALUE].notna()
                              & (round_like_page(every["Possessions"], 0) >= MIN_POSS[kind])])
        m[EST] = round_like_page(m[EST].astype(float), digits(EST)).fillna(0)
        m = m[list(dict.fromkeys(["Player", "Year", "yr", EST, "Possessions", *WEIGHTS, *WEIGHTS.values(),
                                  *SHOOT_SUMS, *SHOOT_PCTS,
                                  *SHOOT_PCTS.values(), *(fga + " expected" for _, fga in GAP_FGA),
                                  *(pct + " gap" for pct, _ in GAP_PCTS)]))].copy()
        for player, g in m.groupby("Player"):
            for span, w in best_spans(g.sort_values("yr", kind="mergesort"), kind, games[player]).items():
                views = VIEW_STATS if span in VIEW_SPANS else {}
                rows.append({"Season type": kind, "Span": span, "Player": player,
                             "Seasons": " ".join(w["Year"]),
                             "Estimated shares": " ".join(f"{v:g}" for v in w[EST]),
                             **{stat: span_value(w, stat) for stat in STATS},
                             **{stat: span_value(w, stat) for stat in views},
                             **(span_shooting(w) if views else {}),
                             **(span_gaps(w) if views else {})})
    shooting = list(dict.fromkeys([*SHOOT_SUMS, *SHOOT_PCTS]))
    out = pd.DataFrame(rows).reindex(columns=["Season type", "Span", "Player", "Seasons", "Estimated shares", *WEIGHTS,
                                              *shooting, *GAPS])
    for stat in [*WEIGHTS, *shooting]:
        out[stat] = round_like_page(out[stat].astype(float), digits(stat))
    for stat in GAPS:
        out[stat] = round_like_page(out[stat].astype(float), GAP_DIGITS)
    order = {s: i for i, s in enumerate(SPANS)}
    return out.sort_values(["Season type", "Span", "Player"], kind="mergesort", ignore_index=True,
                           key=lambda c: c.map(order) if c.name == "Span" else c)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="assets/data/league-table-combined.csv", help="Full-precision combined CSV")
    p.add_argument("--shot-chart", default="assets/data/shot-chart-combined.csv", help="Full-precision combined shot chart")
    p.add_argument("--output", default="assets/data/all-time-peaks.csv", help="Peaks CSV for the website")
    p.add_argument("--title-input", default="assets/data/league-table-combined-title.csv",
                   help="The title baseline's full-precision combined CSV (the seasons' Ceiling factor)")
    args = p.parse_args()
    src = args.input if os.path.isabs(args.input) else os.path.join(REPO_ROOT, args.input)
    dst = args.output if os.path.isabs(args.output) else os.path.join(REPO_ROOT, args.output)
    chart = args.shot_chart if os.path.isabs(args.shot_chart) else os.path.join(REPO_ROOT, args.shot_chart)
    title = args.title_input if os.path.isabs(args.title_input) else os.path.join(REPO_ROOT, args.title_input)
    for f in (src, chart, title):
        if not os.path.exists(f):
            print(f"[ERROR] Missing input: {f}")
            return 1
    master = pd.read_csv(src, keep_default_na=False, na_values=[""], low_memory=False,
                         dtype={"Player": str, "Year": str, "Season type": str, "Tm": str},
                         usecols=list(dict.fromkeys(["Player", "Year", "Season type", "Tm", "Games", "Possessions", EST,
                                                     *(w for w in WEIGHTS if w != CF), *PLAYS, *VIEW_INPUTS,
                                                     *(f"{c} Plays/g" for c in CONTEXTS),
                                                     *(f"{c} rPlays/g" for c in CONTEXTS),
                                                     *(k for k in SHOOT_PCTS if k.endswith(IN_MASTER))])),
                         float_precision="round_trip")
    keys = ["Player", "Year", "Season type"]
    shots = pd.read_csv(chart, keep_default_na=False, na_values=[""], low_memory=False,
                        dtype={"Player": str, "Year": str, "Season type": str},
                        usecols=keys + SHOOT_CHART, float_precision="round_trip")
    # The title baseline's file has the regular season only: the shot chart's rows of the same season types
    shots = shots[shots["Season type"].isin(set(master["Season type"]))].reset_index(drop=True)
    if len(shots) != len(master) or not (shots[keys].to_numpy() == master[keys].to_numpy()).all():
        print("[ERROR] The shot chart's rows don't match the combined CSV's")
        return 1
    master = pd.concat([master, shots[SHOOT_CHART]], axis=1)
    # Each regular season's Ceiling factor, from the title baseline's file (blank in the playoffs)
    cf = pd.read_csv(title, keep_default_na=False, na_values=[""], low_memory=False,
                     dtype={"Player": str, "Year": str, "Season type": str, "Tm": str},
                     usecols=keys + ["Tm", CF], float_precision="round_trip")
    if cf.duplicated(keys + ["Tm"]).any():      # Tm tells apart two players of the same name
        print("[ERROR] Duplicate rows in the title baseline's file")
        return 1
    master = master.merge(cf, on=keys + ["Tm"], how="left", validate="one_to_one")
    out = peaks(master)
    tmp = dst + ".tmp"
    out.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, dst)
    print(f"[OK]   Written: {args.output} ({len(out)} rows, {os.path.getsize(dst) / 1e3:.0f} KB)")
    for kind, g in out.groupby("Season type", sort=False):
        n = g["Span"].value_counts()
        print(f"[INFO] {kind}: " + ", ".join(f"{s} {n.get(s, 0)}" for s in SPANS) + " players")
    return 0


if __name__ == "__main__":
    sys.exit(main())
