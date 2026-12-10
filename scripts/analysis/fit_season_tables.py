"""
scripts/analysis/fit_season_tables.py

Test of a starting zone table for each season, fitted only on that season and the ones before it
(docs/filling_every_cell_plan.md, 3d). Longer windows predicted the next season as well as shorter ones and
moved less from season to season, so the estimate uses one table for every season (ZONE_TABLE in
shot_zones.py) and this script only reports. Same fit as fit_starting_table.py at its lightest end (no cost for
changes from the current table, which only sets where the fit starts), on a window of seasons, each
player-season weighted by his FGA times the season's weight (WINDOW_WEIGHTS, most recent first, then
OLDER_WEIGHT for every season further back; the same first weights as the assisted rates and the play-type
fill's history).

How many seasons (WINDOWS; 99 = every earlier season): for each season from the fourth on, we fit on the
window ending the season before and score the season itself; we take the fewest seasons within TOL of the
lowest total score. We also report how much the starting numbers move from one season's table to the next.

Output:
    docs/season_tables_fit.md           window test, scores, and how much each number moves across seasons
Runs of the estimate are cached in scripts/analysis/starting_table_cache/.

Usage:
    .venv/Scripts/python.exe scripts/analysis/fit_season_tables.py
"""

import argparse
import copy
import os
import pickle
import sys
from datetime import datetime, timezone
from multiprocessing import Pool

import numpy as np

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402
from scripts.analysis import fit_assisted_rates as far  # noqa: E402
from scripts.analysis import fit_starting_table as fst  # noqa: E402

SEASONS = fst.SEASONS
WINDOW_WEIGHTS = (1.0, 0.7, 0.5)
OLDER_WEIGHT = 0.5
WINDOWS = (1, 2, 3, 4, 6, 99)
TOL = 0.003
OUT_DOC = os.path.join(REPO_ROOT, "docs", "season_tables_fit.md")


def window(seasons: list[str], last: str, k: int) -> dict[str, float]:
    i = seasons.index(last)
    return {seasons[i - j]: (WINDOW_WEIGHTS[j] if j < len(WINDOW_WEIGHTS) else OLDER_WEIGHT)
            for j in range(k) if i - j >= 0}


def window_name(k: int) -> str:
    return "every earlier season" if k == 99 else f"{k} season{'s' if k > 1 else ''}"


class Fitter:
    def __init__(self, pool, rows, real, rates, J, theta0, A0, base, workers):
        self.pool, self.rows, self.real, self.rates = pool, rows, real, rates
        self.J, self.theta0, self.A0, self.base, self.workers = J, theta0, A0, base, workers
        self.done: dict = {}

    def sub(self, seasons: list[str]):
        idx = np.isin(self.real["season"], seasons)
        rows = [r for r, k in zip(self.rows, idx) if k]
        real = {k: v[idx] for k, v in self.real.items()}
        run = fst.Runner(self.pool, seasons, {s: self.rates[s] for s in seasons}, rows, self.workers)
        return idx, real, run

    def fit(self, wmap: dict[str, float]) -> np.ndarray:
        key = tuple(sorted(wmap.items()))
        if key in self.done:
            return self.done[key]
        seasons = sorted(wmap)
        idx, real, run = self.sub(seasons)
        real["fga"] = real["fga"] * np.array([wmap[s] for s in real["season"]])
        th, _, log = fst.fit_full(run, self.J[idx], self.theta0, self.A0[idx], self.base, real, 0.0)
        print(f"[INFO] Fitted on {', '.join(seasons)}: {len(log)} rounds", flush=True)
        self.done[key] = th
        return th

    def score_on(self, table: dict, season: str) -> float:
        idx, real, run = self.sub([season])
        return fst.score(run(table), real)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=12)
    args = parser.parse_args()
    seasons = SEASONS
    base = copy.deepcopy(sz.ZONE_TABLE)
    theta0 = fst.to_vector(base)
    rows, real = fst.real_rows(seasons)
    rates = fst.season_rates(seasons)
    with open(os.path.join(fst.CACHE, "results.pkl"), "rb") as f:
        all_season = pickle.load(f)["results"]["Largest changes"]["table"]

    with Pool(args.workers) as pool:
        run = fst.Runner(pool, seasons, rates, rows, args.workers)
        A0 = run(base)
        J = fst.jacobian(run, theta0, base, A0)
        F = Fitter(pool, rows, real, rates, J, theta0, A0, base, args.workers)

        targets = seasons[len(WINDOW_WEIGHTS):]
        test = {k: {} for k in WINDOWS}
        test_tables = {k: {} for k in WINDOWS}
        ref = {}
        for t in targets:
            prev = seasons[seasons.index(t) - 1]
            for k in test:
                th = F.fit(window(seasons, prev, k))
                test_tables[k][t] = th
                test[k][t] = F.score_on(fst.to_table(th, base), t)
            ref[t] = {"Current table": F.score_on(base, t), "One table, fitted on every season": F.score_on(all_season, t)}
            print(f"[INFO] {t}: " + ", ".join(f"{window_name(k)} {test[k][t]:.3%}" for k in test), flush=True)
        totals = {k: float(np.mean(list(v.values()))) for k, v in test.items()}
        best = min(totals.values())
        chosen = min(k for k, v in totals.items() if v <= best * (1 + TOL))
        # mean absolute change in the starting numbers from one season's table to the next (shares rescaled)
        def flat(th):
            t = fst.to_table(th, base)
            return np.array([x for sl in sz.SLUGS for x in (*t[sl][0], t[sl][1], t[sl][2])])
        moves = {k: float(np.mean([np.abs(flat(test_tables[k][b]) - flat(test_tables[k][a])).mean()
                                   for a, b in zip(targets[:-1], targets[1:])])) for k in WINDOWS}

        tables = {s: fst.to_table(F.fit(window(seasons, s, chosen)), base) for s in seasons}
        own = {s: F.score_on(tables[s], s) for s in seasons}

    L = ["# Starting zone table for each season\n",
         f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} by `scripts/analysis/fit_season_tables.py`.\n",
         "Each season's table is fitted on that season and the ones before it (weights "
         f"{', '.join(str(w) for w in WINDOW_WEIGHTS)}, most recent first, then {OLDER_WEIGHT} further back), with no cost for changes from the current "
         "table. Score: share of each player's assisted and unassisted makes placed in the wrong zone, averaged, then "
         "over players weighted by FGA (lower is better).\n",
         "## How many seasons\n",
         f"Fit on the window ending the season before, scored on the season itself; mean over {targets[0]} to "
         f"{targets[-1]}. We use the fewest seasons within {TOL:.1%} of the lowest: {window_name(chosen)}. Early seasons have fewer "
         "earlier seasons than a long window asks for; there the window holds all of them. Move: average change "
         "in a starting number from one season's table to the next.\n",
         "| Seasons in the window | Mean score, next season | vs lowest | Move |", "|---|---|---|---|"]
    for k, v in totals.items():
        L.append(f"| {window_name(k)} | {v:.3%} | {v / best - 1:+.1%} | {moves[k]:.3f} |")
    L += ["", "## Next season, by season\n",
          "| Season | " + " | ".join(window_name(k) for k in test) + " | Current table | One table, fitted on every season (uses later seasons) |",
          "|---|" + "---|" * (len(test) + 2)]
    for t in targets:
        L.append(f"| {t} | " + " | ".join(f"{test[k][t]:.2%}" for k in test) +
                 f" | {ref[t]['Current table']:.2%} | {ref[t]['One table, fitted on every season']:.2%} |")
    L += ["", "## Each season's own table on that season\n", "| Season | Score |", "|---|---|"]
    for s in seasons:
        L.append(f"| {s} | {own[s]:.2%} |")
    L += ["", "## How much each number moves across seasons\n",
          "Starting numbers (two-point shares rescaled to sum to 1). Current: the table before fitting.\n",
          "| Play type | Number | Current | Lowest | Highest | " + seasons[-1] + " |", "|---|---|---|---|---|---|"]
    for s in sz.SLUGS:
        labels = [(f"share of twos at {z}", lambda t, k=k: t[s][0][k]) for k, z in enumerate(fst.ZONE2)]
        labels += [("catch-and-shoot share of 2-pt jumpers", lambda t: t[s][1]), ("catch-and-shoot share of threes", lambda t: t[s][2])]
        for label, get in labels:
            vals = [get(tables[x]) for x in seasons]
            if max(vals) < 0.005 and get(base) < 0.005:
                continue
            if label.startswith("catch") and s not in fst.CS_FREE + ["postup"]:
                continue
            L.append(f"| {far.LABEL[s]} | {label} | {get(base):.2f} | {min(vals):.2f} | {max(vals):.2f} | {vals[-1]:.2f} |")
    with open(OUT_DOC, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print(f"[OK] Wrote {OUT_DOC}")


if __name__ == "__main__":
    main()
