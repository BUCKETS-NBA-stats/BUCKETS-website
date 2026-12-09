"""
scripts/analysis/passer_dribble_share.py

Tests whether each passer's own share of assisted points on shots without a dribble move should replace
the one league share (PCT_AST_PTS_IN_PA) we multiply every passer's assisted points by, and how much
padding it needs. Plan: docs/filling_every_cell_plan.md, 2b.

NBA.com's potential assists count only passes followed by a shot within one dribble; its assisted points
count every assist. Today every passer's assisted points are multiplied by the league share of assisted
points on shots within one dribble (0.817 in 2025-26). The play-by-play describes each shot; a shot whose
description has a dribble word (DRIBBLE_WORDS) followed a dribble move. The descriptions only roughly
track dribbles ("driving" covers one-dribble drives too, and fewer shots were described in early seasons),
so we use how far a passer sits from the league, not his share itself. Each arena's scorekeepers write
dribble words more or less often, so his dribble points are first compared with what the arenas he played
in would record for an average team (arena effects, scripts/stage/passer_dribble.py):

    his ratio      = (his share within one dribble at an average arena) / league's
    padded ratio   = (his points without a dribble word / league share + K) / (his assisted points + K)
    his factor     = min(1, PCT_AST_PTS_IN_PA x padded ratio)

Tested the way PADDING_VOLUME (PPPA) and the play-type fill's padding were set:
  - Year over year: predict each passer's ratio in a season from the season before; RMSE across passers
    (each counted once) with MIN_MAKES+ assisted makes in both seasons; the least K whose RMSE is within
    TOLERANCE of the best. A passer's factor uses only this season's passes, as padded PPPA does: what we
    estimate is how many of this season's assisted points came within one dribble. For reference the doc
    also gives the best RMSE from his three earlier seasons (weights 1, 0.7, 0.5).
  - Each season on its own: one half of each passer's games (odd / even) predicts the other half, both
    ways round. A season uses passers' own shares only if the padded ratio beats the league value there
    by more than TOLERANCE; otherwise it keeps the league value.
  - Spread of the padded ratio at each K.

Inputs:  assets/data/raw/{season}/regular/nba_pbp_shots.parquet, nba_games.parquet, pct_ast_pts_in_pa.json
Output:  docs/passer_dribble_share_results.md; scripts/analysis/passer_dribble_share_cache/passers.parquet
Analysis only.
"""

import json
import os
import re
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT_ = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT_ not in sys.path:
    sys.path.insert(0, REPO_ROOT_)
import scripts.stage.passer_dribble as pdr  # noqa: E402
from scripts.calculate.config import DRIBBLE_WORDS  # noqa: E402

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RAW = os.path.join(REPO_ROOT, "assets", "data", "raw")
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "passer_dribble_share_results.md")
CACHE = os.path.join(REPO_ROOT, "scripts", "analysis", "passer_dribble_share_cache")

SEASONS = [f"{y}-{str(y + 1)[-2:]}" for y in range(2013, 2026)]   # complete seasons
MIN_MAKES = 50          # assisted makes in each season (PPPA: 50 playmaking plays in each)
MIN_MAKES_HALF = 25     # assisted makes in each half of a season
TOLERANCE = 0.003
WEIGHTS_REFERENCE = (1.0, 0.7, 0.5)
K_GRID = [0, 25, 50, 100, 150, 200, 300, 400, 500, 750, 1000, 1500, 2000, 3000, 5000, 10000, 1e9]
LEAGUE = 1e9            # K this large = the league value for everyone


def passers(season: str) -> tuple[pd.DataFrame, pd.Series]:
    """Per passer x half of his games (odd / even, in game order): assisted makes, assisted points, points
    within one dribble at an average arena (scripts/stage/passer_dribble.py). Arena effects fitted on the
    whole season."""
    R = os.path.join(RAW, season, "regular")
    games = pd.read_parquet(os.path.join(R, "nba_games.parquet"))
    a = pdr.assisted_makes(pd.read_parquet(os.path.join(R, "nba_pbp_shots.parquet")), games)
    eff = pdr.arena_effects(a)
    a["exp"] = a["pts"] * a["arena"].map(eff).fillna(1.0)
    a = a.sort_values("game_id")
    a["half"] = a.groupby("PLAYER_ID")["game_id"].transform(lambda g: pd.factorize(g)[0] % 2)
    g = a.groupby(["PLAYER_ID", "half"]).agg(makes=("pts", "size"), pts=("pts", "sum"), drib=("drib", "sum"),
                                             exp=("exp", "sum")).reset_index()
    g["plain"] = g["pts"] * (1 - (g["drib"] / g["exp"].clip(lower=1e-9)).clip(0, 1))
    g["season"] = season
    return g, eff


ARENA = {1610612737: "ATL", 1610612738: "BOS", 1610612751: "BKN", 1610612766: "CHA", 1610612741: "CHI",
         1610612739: "CLE", 1610612742: "DAL", 1610612743: "DEN", 1610612765: "DET", 1610612744: "GSW",
         1610612745: "HOU", 1610612754: "IND", 1610612746: "LAC", 1610612747: "LAL", 1610612763: "MEM",
         1610612748: "MIA", 1610612749: "MIL", 1610612750: "MIN", 1610612740: "NOP", 1610612752: "NYK",
         1610612760: "OKC", 1610612753: "ORL", 1610612755: "PHI", 1610612756: "PHX", 1610612757: "POR",
         1610612758: "SAC", 1610612759: "SAS", 1610612761: "TOR", 1610612762: "UTA", 1610612764: "WAS",
         pdr.NEUTRAL: "neutral sites", pdr.BUBBLE: "Orlando restart"}


def pct_ast(season: str) -> float:
    with open(os.path.join(RAW, season, "regular", "pct_ast_pts_in_pa.json"), encoding="utf-8") as f:
        return float(json.load(f)["values"]["PCT_AST_PTS_IN_PA"])


def pred(hp: pd.Series, hq: pd.Series, K: float) -> pd.Series:
    """Padded ratio from league-relative plain points hp and assisted points hq."""
    return (hp + K) / (hq + K)


def rmse(y, p) -> float:
    return float(np.sqrt(((y - p) ** 2).mean()))


def main() -> int:
    os.makedirs(CACHE, exist_ok=True)
    res_p = {s: passers(s) for s in SEASONS + ["2026-27"]}
    halves = pd.concat([r[0] for r in res_p.values()], ignore_index=True)
    effects = {s: r[1] for s, r in res_p.items()}
    halves.to_parquet(os.path.join(CACHE, "passers.parquet"), index=False)
    full = halves.groupby(["season", "PLAYER_ID"])[["makes", "pts", "drib", "exp"]].sum().reset_index()
    full["plain"] = full["pts"] * (1 - (full["drib"] / full["exp"].clip(lower=1e-9)).clip(0, 1))
    lg = full.groupby("season").apply(lambda x: x["plain"].sum() / x["pts"].sum())
    full["L"] = full["season"].map(lg)
    full["ratio"] = full["plain"] / full["pts"] / full["L"]
    full["rel"] = full["plain"] / full["L"]          # league-relative plain points
    by = {s: full[full["season"] == s].set_index("PLAYER_ID") for s in lg.index}

    # ── Each season on its own: odd/even halves ──────────────────────────────────────────────────────
    season_rows = []
    for s in SEASONS + ["2026-27"]:
        h = halves[halves["season"] == s].pivot(index="PLAYER_ID", columns="half", values=["makes", "pts", "plain"])
        h = h[(h["makes"][0] >= MIN_MAKES_HALF) & (h["makes"][1] >= MIN_MAKES_HALF)]
        L = lg[s]
        ys, ps = [], {K: [] for K in K_GRID}
        for a, b in ((0, 1), (1, 0)):
            y = h["plain"][b] / h["pts"][b] / L
            ys.append(y)
            for K in K_GRID:
                ps[K].append(pred(h["plain"][a] / L, h["pts"][a], K))
        y = pd.concat(ys)
        r = {K: rmse(y, pd.concat(ps[K])) for K in K_GRID}
        r1, r2 = h["plain"][0] / h["pts"][0], h["plain"][1] / h["pts"][1]
        season_rows.append({"season": s, "L": L, "passers": len(h), "r": r,
                            "corr": float(np.corrcoef(r1, r2)[0, 1])})

    # ── Year over year ───────────────────────────────────────────────────────────────────────────────
    def sample(weights: tuple) -> pd.DataFrame:
        out = []
        for i, s in enumerate(SEASONS[1:], start=1):
            t, prev = by[s], by[SEASONS[i - 1]]
            t = t[(t["makes"] >= MIN_MAKES) & (prev["makes"].reindex(t.index).fillna(0) >= MIN_MAKES)]
            hp = pd.Series(0.0, index=t.index)
            hq = pd.Series(0.0, index=t.index)
            for j, w in enumerate(weights, start=1):
                if i - j < 0:
                    break
                pr = by[SEASONS[i - j]]
                hp += w * pr["rel"].reindex(t.index).fillna(0.0)
                hq += w * pr["pts"].reindex(t.index).fillna(0.0)
            out.append(pd.DataFrame({"season": s, "hp": hp, "hq": hq, "y": t["ratio"]}))
        d = pd.concat(out)
        return d[d["season"].isin(seasons_own)]

    def season_check(K: float) -> list[str]:
        """Seasons where the padded ratio at K beats the league value on the other half by > TOLERANCE."""
        for x in season_rows:
            x["gain"] = 1 - x["r"][K] / x["r"][LEAGUE]
            x["uses_own"] = x["r"][K] < x["r"][LEAGUE] * (1 - TOLERANCE)
        return [x["season"] for x in season_rows if x["uses_own"]]

    def curve(d: pd.DataFrame) -> dict:
        return {K: rmse(d["y"], pred(d["hp"], d["hq"], K)) for K in K_GRID}

    def lightest(r: dict) -> float:
        best = min(r.values())
        return min(K for K in K_GRID if r[K] <= best * (1 + TOLERANCE))

    # K from every season, then the seasons that pass at that K, then K again on those (repeat until settled)
    seasons_own = SEASONS + ["2026-27"]
    for _ in range(5):
        d = sample((1.0,))
        r = curve(d)
        K = lightest(r)
        new = season_check(K)
        if new == seasons_own:
            break
        seasons_own = new
    d = sample((1.0,))
    r = curve(d)
    best3 = min(curve(sample(WEIGHTS_REFERENCE)).values())
    K = lightest(r)
    eq = [x for x in K_GRID if r[x] <= min(r.values()) * (1 + TOLERANCE)]
    sd = {x: float(pred(d["hp"], d["hq"], x).std()) for x in K_GRID}
    recent = SEASONS[-3:]
    K_early = lightest(curve(d[~d["season"].isin(recent)]))
    r_late = curve(d[d["season"].isin(recent)])
    fold = [lightest(curve(d[d["season"] != s])) for s in d["season"].unique()]

    # ── Doc ──────────────────────────────────────────────────────────────────────────────────────────
    lab = lambda x: "league value" if x >= LEAGUE else f"{x:,.0f}"
    L = [
        "# Each passer's share of assisted points within one dribble: results",
        "",
        f"**Generated:** {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC  ",
        "**Script:** `scripts/analysis/passer_dribble_share.py`  ",
        "**Plan:** `docs/filling_every_cell_plan.md`, 2b",
        "",
        "NBA.com's potential assists count only passes followed by a shot within one dribble, but its assisted "
        "points count every assist, so we multiply each passer's assisted points by the league share of assisted "
        "points on shots within one dribble (PCT_AST_PTS_IN_PA). Here we test using each passer's own share. A shot "
        f"whose play-by-play description has a dribble word ({', '.join(DRIBBLE_WORDS)}; spaces and hyphens "
        "ignored) counts as after a dribble. Descriptions only roughly track dribbles, so we use each passer's "
        "share divided by the league's (his ratio), times PCT_AST_PTS_IN_PA, never above 1.",
        "",
        "## Arena effects",
        "",
        "How often each arena's scorekeepers write a dribble word on assisted shots, against the league (1 = "
        "average), with each team's own style taken out: every team plays in every arena, so the two can be "
        "told apart. A passer's share is compared with what the arenas he played in would record for an average "
        "team. Neutral-site games form one group, and the 2019-20 restart in Orlando another.",
        "",
        "| Season | Lowest | Highest | Spread (SD) |",
        "|---|---|---|---|",
    ] + [f"| {s} | {ARENA.get(e.idxmin(), e.idxmin())} {e.min():.2f} | {ARENA.get(e.idxmax(), e.idxmax())} {e.max():.2f} | "
         f"{e[e.index > 0].std():.2f} |" for s, e in effects.items()] + [
        "",
        "## Each season on its own",
        "",
        f"One half of each passer's games (odd / even) predicts the other half, both ways round; passers with "
        f"{MIN_MAKES_HALF}+ assisted makes in each half. A season uses passers' own shares if the padded ratio, at "
        "the padding chosen below, beats the league value there by more than 0.3%; otherwise every passer gets the "
        "league value. Correlation is between the two halves' unpadded shares.",
        "",
        "| Season | League share without a dribble word | Passers | Halves agree (correlation) | Gain over league value at K | Uses own shares |",
        "|---|---|---|---|---|---|",
    ]
    for x in season_rows:
        L.append(f"| {x['season']} | {x['L']:.3f} | {x['passers']} | {x['corr']:.2f} | {x['gain']:.1%} | "
                 f"{'Yes' if x['uses_own'] else 'No'} |")
    L += [
        "",
        "## Padding, year over year",
        "",
        f"Each passer's ratio in a season predicted from the season before; passers with {MIN_MAKES}+ assisted "
        f"makes in both seasons, seasons that use own shares ({len(d):,} passer-seasons). K is in assisted points. His factor uses only this "
        "season's passes, as padded PPPA does: we estimate how many of this season's assisted points came within "
        "one dribble, and earlier seasons had other teammates.",
        "",
        f"For reference, predicting from his three earlier seasons (weights 1, 0.7, 0.5) gives a best RMSE of "
        f"{best3:.4f}, against {min(r.values()):.4f} from one.",
        "",
        "| K | RMSE | Over the best | SD of padded ratio |",
        "|---|---|---|---|",
    ]
    best = min(r.values())
    for x in K_GRID:
        L.append(f"| {lab(x)} | {r[x]:.4f} | {r[x] / best - 1:.2%} | {sd[x]:.3f} |")
    L += [
        "",
        f"**K chosen: {K:,.0f}** (least within 0.3% of the best; equal range {min(eq):,.0f}-{lab(max(eq))}).",
        "",
        f"Leave-recent-out: K chosen on the seasons before {recent[0]} is {lab(K_early)}; on the last three "
        f"seasons the chosen K is {r_late[K] / min(r_late.values()) - 1:.2%} over their best. "
        f"Leave-one-season-out: K chosen ranges {lab(min(fold))}-{lab(max(fold))}.",
    ]
    with open(RESULTS_DOC, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print(f"[OK] Wrote {RESULTS_DOC}")
    print("seasons using own shares:", seasons_own)
    print(f"K {K}, equal range {min(eq)}-{max(eq)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
