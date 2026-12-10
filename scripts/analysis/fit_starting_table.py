"""
scripts/analysis/fit_starting_table.py

Fits the starting zone table (ZONE_TABLE in scripts/calculate/shot_zones.py) to the play-by-play
(docs/filling_every_cell_plan.md, 3d). Analysis only: a fitted table is copied by hand into shot_zones.py
once its rows are approved.

What changes: for each play type, the split of its twos across 0-3, 3-10, 10-16 ft and 16 ft-3PT (Open Rim
and Putbacks: 0-3 and 3-10 only), and the catch-and-shoot share of its two-point jumpers and of its threes
for Roll/Pop, Handoff, Spot-Up, Off-Screen and Transition. Post-Up's catch-and-shoot share of two-point
jumpers is free too (0 now). ISO, PnR Ball Handler and Misc never catch and shoot.

Score: for each player and season, his estimated makes by play type and kind of shot (shot_zones.player_grid,
with the description minimums) times that season's assisted rates (fit_assisted_rates.py, that season and
the one before) give his expected assisted and unassisted makes in each zone. We compare them with his real
ones: the share of his assisted makes in the wrong zone and the same for unassisted makes, averaged, then
averaged over players weighted by FGA. The rates stay fixed throughout.

Cost of changes: each number's change as a share of the current number, squared (Post-Up's catch-and-shoot
share, now 0: the change itself, squared, so 0.10 costs as much as a 10% change elsewhere), summed and
times a weight. We fit score + weight x cost.

How: one run of the estimate over every player and season takes about 40 seconds on 12 cores, so we don't
search one number at a time. We measure how each number moves every player's expected assisted makes (one
run per number, at the current table), fit on that straight-line approximation, then run the estimate at the
new table and correct the approximation by what it got wrong, until the table stops moving.

Weight: players are split into two halves (by player, all his seasons in one half). We fit on one half and
score the other, both ways, at each weight in WEIGHTS. Every weight whose held-out score is within TOL of the
best is equally good; we report the heaviest (smallest changes) and the lightest (largest changes).

Seasons: each end is also fitted on 2013-14 to 2018-19 and on 2019-20 to 2025-26 alone, and scored on the
other half, to see whether one table works for every season.

Output: docs/starting_table_fit.md. Cache (runs of the estimate): scripts/analysis/starting_table_cache/.

Usage:
    .venv/Scripts/python.exe scripts/analysis/fit_starting_table.py
    .venv/Scripts/python.exe scripts/analysis/fit_starting_table.py --seasons 2024-25 2025-26 --workers 12
"""

import argparse
import copy
import hashlib
import json
import os
import pickle
import sys
from datetime import datetime, timezone
from multiprocessing import Pool

import numpy as np
import pandas as pd
from scipy.optimize import minimize

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402
from scripts.analysis import fit_assisted_rates as far  # noqa: E402

SEASONS = far.SEASONS
EARLY = SEASONS[:6]                 # 2013-14 to 2018-19
LATE = SEASONS[6:]                  # 2019-20 to 2025-26
RATE_WINDOW = 2                     # seasons per window for the assisted rates (docs/assisted_rates_results.md)
WEIGHTS = [0.0] + list(np.logspace(-5, 0, 16))
TOL = 0.003                         # as for padding: within 0.3% of the best held-out score
CS_FREE = ["prrollman", "handoff", "spotup", "offscreen", "transition"]
MAX_ROUNDS = 10
CACHE = os.path.join(REPO_ROOT, "scripts", "analysis", "starting_table_cache")
OUT_PATH = os.path.join(REPO_ROOT, "docs", "starting_table_fit.md")
ZONE2 = ["0-3", "3-10", "10-16", "16-3PT"]


# ── The table as a vector ────────────────────────────────────────────────────

def free_params() -> list[tuple[str, str, int]]:
    out = []
    for s in sz.SLUGS:
        out += [(s, "two", k) for k in range(2 if s in sz.RIM_ONLY else 4)]
    for s in CS_FREE:
        out += [(s, "cs2", 0), (s, "cs3", 0)]
    out.append(("postup", "cs2", 0))
    return out


PARAMS = free_params()


def to_vector(table: dict) -> np.ndarray:
    v = []
    for s, kind, k in PARAMS:
        twos, cs2, cs3 = table[s]
        v.append(twos[k] if kind == "two" else (cs2 if kind == "cs2" else cs3))
    return np.array(v, dtype=float)


def to_table(theta: np.ndarray, base: dict) -> dict:
    t = copy.deepcopy(base)
    for s in sz.SLUGS:
        twos, cs2, cs3 = t[s]
        twos = list(twos)
        idx = [i for i, p in enumerate(PARAMS) if p[0] == s and p[1] == "two"]
        raw = np.array([theta[i] for i in idx])
        raw = raw / raw.sum()
        for (_, _, k), x in zip([PARAMS[i] for i in idx], raw):
            twos[k] = float(x)
        for i, (ps, kind, _) in enumerate(PARAMS):
            if ps == s and kind == "cs2":
                cs2 = float(theta[i])
            if ps == s and kind == "cs3":
                cs3 = float(theta[i])
        t[s] = (tuple(twos), cs2, cs3)
    return t


_TWO_GROUPS = [np.array([i for i, p in enumerate(PARAMS) if p[0] == s and p[1] == "two"]) for s in sz.SLUGS]
_CS_IDX = np.array([i for i, p in enumerate(PARAMS) if p[1] != "two"])
_OLD: dict = {}


def cost(theta: np.ndarray, base: dict) -> float:
    """Sum of squared changes as a share of the current number (absolute where the current number is 0).
    Two-point shares are compared after rescaling each play type's to sum to 1."""
    if id(base) not in _OLD:
        _OLD[id(base)] = to_vector(base)
    old = _OLD[id(base)]
    c = 0.0
    for g in _TWO_GROUPS:
        new, o = theta[g] / theta[g].sum(), old[g] / old[g].sum()
        c += float((((new - o) / o) ** 2).sum())
    n, o = theta[_CS_IDX], old[_CS_IDX]
    return c + float(np.where(o > 0, ((n - o) / np.where(o > 0, o, 1.0)) ** 2, (n - o) ** 2).sum())


# ── Runs of the estimate (in worker processes) ───────────────────────────────

_STATE: dict = {}


def _season(season: str):
    if season not in _STATE:
        st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
              .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
        d = sz.inputs_from_staging(st)
        _STATE[season] = (d, list(sz.player_inputs(d)))
    return _STATE[season]


def _run_part(args):
    season, part, n_parts, table, rate = args
    sz.ZONE_TABLE = table
    d, inp = _season(season)
    lg = sz.league_numbers(d)
    out = {}
    for pid, fga, fgm, fg3m, share, zfg, trk, mins in inp[part::n_parts]:
        _, mk = sz.player_grid(fga, fgm, fg3m, share, zfg, trk, lg, mins)
        out[int(pid)] = far.features(mk, True) @ rate
    return season, out


def _league_part(args):
    """Attempts summed over the part's players: play types x cells."""
    season, part, n_parts, table = args
    sz.ZONE_TABLE = table
    d, inp = _season(season)
    lg = sz.league_numbers(d)
    tot = np.zeros((len(sz.SLUGS), len(sz.CELLS)))
    for pid, fga, fgm, fg3m, share, zfg, trk, mins in inp[part::n_parts]:
        att, _ = sz.player_grid(fga, fgm, fg3m, share, zfg, trk, lg, mins)
        tot += np.nan_to_num(att)
    return tot


class Runner:
    """Expected assisted makes by zone for every row (player-season) under a table; cached on disk."""

    def __init__(self, pool, seasons, rates, rows, workers):
        self.pool, self.seasons, self.rates, self.rows = pool, seasons, rates, rows
        self.n_parts = max(2, -(-workers // len(seasons)))
        os.makedirs(CACHE, exist_ok=True)

    def __call__(self, table: dict) -> np.ndarray:
        key = hashlib.md5(json.dumps({s: table[s] for s in sz.SLUGS}, sort_keys=True).encode()
                          + "|".join(self.seasons).encode()).hexdigest()
        path = os.path.join(CACHE, f"run_{key}.pkl")
        if os.path.exists(path):
            with open(path, "rb") as f:
                return pickle.load(f)
        jobs = [(s, p, self.n_parts, table, self.rates[s]) for s in self.seasons for p in range(self.n_parts)]
        got = {}
        for season, out in self.pool.imap_unordered(_run_part, jobs):
            got.setdefault(season, {}).update(out)
        A = np.array([got[s].get(pid, np.zeros(5)) for s, pid in self.rows])
        with open(path, "wb") as f:
            pickle.dump(A, f)
        return A

    def league(self, table: dict) -> np.ndarray:
        """League attempts by play type and cell over every season, after scaling to each player's totals."""
        jobs = [(s, p, self.n_parts, table) for s in self.seasons for p in range(self.n_parts)]
        return sum(self.pool.imap_unordered(_league_part, jobs))


# ── Score ─────────────────────────────────────────────────────────────────────

def score(A: np.ndarray, real: dict, mask: np.ndarray | None = None, eps: float = 0.0) -> float:
    """FGA-weighted mean over players of (assisted misplaced + unassisted misplaced) / 2."""
    a, m, w = real["ast"], real["makes"], real["fga"]
    if mask is not None:
        A, a, m, w = A[mask], a[mask], m[mask], w[mask]
    U, u = m - A, m - a
    tot = []
    for P, R in ((A, a), (U, u)):
        ps, rs = P.sum(axis=1), R.sum(axis=1)
        ok = (ps > 0.5) & (rs > 0.5)
        d = P / np.maximum(ps, 1e-9)[:, None] - R / np.maximum(rs, 1e-9)[:, None]
        tot.append((np.sqrt(d ** 2 + eps ** 2).sum(axis=1) / 2, ok))
    ok = tot[0][1] & tot[1][1]
    s = (tot[0][0] + tot[1][0]) / 2
    return float((w * s)[ok].sum() / w[ok].sum())


# ── Fit on the straight-line approximation ───────────────────────────────────

def jacobian(run: Runner, theta0: np.ndarray, base: dict, A0: np.ndarray) -> np.ndarray:
    cols = []
    for j, (s, kind, _) in enumerate(PARAMS):
        h = theta0[j] * 0.10 if kind == "two" else (0.05 if theta0[j] <= 0.95 else -0.05)
        th = theta0.copy()
        th[j] += h
        cols.append((run(to_table(th, base)) - A0) / h)
        print(f"[INFO] Jacobian {j + 1}/{len(PARAMS)} ({s} {kind})", flush=True)
    return np.stack(cols, axis=2)


def bounds_around(theta: np.ndarray, radius: float = 1.0) -> list[tuple[float, float]]:
    """How far one round may move each number: shares by up to 60% x radius, catch-and-shoot shares by
    0.2 x radius."""
    out = []
    for x, (_, kind, _) in zip(theta, PARAMS):
        if kind == "two":
            f = 1 + 0.6 * radius
            out.append((max(1e-3, x / f), min(1.0, x * f)) if x > 0 else (0.0, 0.0))
        else:
            out.append((max(0.0, x - 0.2 * radius), min(1.0, x + 0.2 * radius)))
    return out


def score_grad(A: np.ndarray, real: dict, mask: np.ndarray | None, eps: float) -> tuple[float, np.ndarray]:
    """score() with smoothing eps, and its gradient with respect to A (rows outside mask get 0)."""
    a, m, w = real["ast"], real["makes"], real["fga"]
    keep = np.ones(len(A), bool) if mask is None else mask
    G = np.zeros_like(A)
    A_, a_, m_, w_ = A[keep], a[keep], m[keep], w[keep]
    parts = []
    for P, R, sign in ((A_, a_, 1.0), (m_ - A_, m_ - a_, -1.0)):
        ps, rs = P.sum(axis=1), R.sum(axis=1)
        d = P / np.maximum(ps, 1e-9)[:, None] - R / np.maximum(rs, 1e-9)[:, None]
        root = np.sqrt(d ** 2 + eps ** 2)
        g = d / root
        dP = 0.5 * (g - (g * P).sum(axis=1, keepdims=True) / np.maximum(ps, 1e-9)[:, None]) / np.maximum(ps, 1e-9)[:, None]
        parts.append((root.sum(axis=1) / 2, (ps > 0.5) & (rs > 0.5), sign * dP))
    ok = parts[0][1] & parts[1][1]
    W = w_[ok].sum()
    val = float((w_ * (parts[0][0] + parts[1][0]) / 2)[ok].sum() / W)
    g = np.where(ok[:, None], (w_[:, None] / W) * (parts[0][2] + parts[1][2]) / 2, 0.0)
    G[keep] = g
    return val, G


def solve(Aref, thref, J, base, real, weight, mask, start, radius: float = 1.0) -> np.ndarray:
    """Minimize score + weight x cost with A(theta) = Aref + J (theta - thref)."""
    Jk = J if mask is None else J[mask]
    Ak = Aref if mask is None else Aref[mask]
    rk = real if mask is None else {k: v[mask] for k, v in real.items()}

    def f(th):
        A = Ak + np.einsum("nzp,p->nz", Jk, th - thref)
        val, G = score_grad(A, rk, None, 1e-3)
        grad = np.einsum("nz,nzp->p", G, Jk)
        if weight > 0:
            c0 = cost(th, base)
            val += weight * c0
            h = 1e-6
            for j in range(len(th)):
                t2 = th.copy()
                t2[j] += h
                grad[j] += weight * (cost(t2, base) - c0) / h
        return val, grad
    res = minimize(f, start, jac=True, method="L-BFGS-B", bounds=bounds_around(thref, radius), options={"maxiter": 1000})
    return res.x


def fit_full(run, J, theta0, A0, base, real, weight, mask=None) -> tuple[np.ndarray, np.ndarray, list]:
    """Fit on the approximation, run the estimate at the new table and correct the approximation there;
    repeat until it settles. A round that does worse (score + weight x cost, full run) is dropped and the
    next round may move numbers only half as far."""
    obj = lambda A, th: score(A, real, mask) + weight * cost(th, base)  # noqa: E731
    th, A = theta0.copy(), A0
    best = obj(A, th)
    radius, log = 1.0, []
    for r in range(MAX_ROUNDS):
        new = solve(A, th, J, base, real, weight, mask, th, radius)
        A_new = run(to_table(new, base))
        moved = float(np.abs(new - th).max())
        o = obj(A_new, new)
        kept = o < best
        log.append((r + 1, score(A_new, real, mask), moved, kept))
        print(f"[INFO] weight {weight:.2g} round {r + 1}: score {log[-1][1]:.4%}, largest move {moved:.3f}, "
              f"{'kept' if kept else 'dropped'}", flush=True)
        if kept:
            th, A, best = new, A_new, o
        else:
            radius /= 2
        if (kept and moved < 0.005) or radius < 1 / 16:
            break
    return th, A, log


# ── Main ──────────────────────────────────────────────────────────────────────

def real_rows(seasons: list[str]) -> tuple[list, dict]:
    rows, ast, makes, fga, season = [], [], [], [], []
    for s in seasons:
        a, m, _ = far.real_makes(s)
        st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{s}__regular.parquet"))
              .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
        d = sz.inputs_from_staging(st)
        for pid, *_ in sz.player_inputs(d):
            pid = int(pid)
            if pid not in m.index:
                continue
            rows.append((s, pid))
            ast.append(a.loc[pid].to_numpy(float))
            makes.append(m.loc[pid].to_numpy(float))
            fga.append(float(st.loc[pid, "nba_trad__FGA"]))
            season.append(s)
    return rows, {"ast": np.array(ast), "makes": np.array(makes), "fga": np.array(fga), "season": np.array(season)}


def season_rates(seasons: list[str]) -> dict:
    data = far.assemble(far.SEASONS, "current", True)
    return {s: np.nan_to_num(far.fit(data, None, far.window_weights(data, far.SEASONS, s, RATE_WINDOW)))
            for s in seasons}


def fmt_table_rows(tables: dict) -> list[str]:
    names = list(tables)
    L = ["| Play type | Number | " + " | ".join(names) + " |", "|---|---|" + "---|" * len(names)]
    base = tables[names[0]]
    for s in sz.SLUGS:
        rows = [(z, lambda t, k=k: t[s][0][k]) for k, z in enumerate(ZONE2) if base[s][0][k] > 0 or s not in sz.RIM_ONLY]
        rows += [("catch-and-shoot share of 2-pt jumpers", lambda t: t[s][1]), ("catch-and-shoot share of threes", lambda t: t[s][2])]
        for label, get in rows:
            vals = [get(tables[n]) for n in names]
            if label.startswith("catch") and all(v == vals[0] for v in vals) and s not in CS_FREE + ["postup"]:
                continue
            cells = [f"{vals[0]:.2f}"] + [f"{v:.2f}" + (f" ({(v - vals[0]) / vals[0]:+.0%})" if vals[0] > 0 and abs(v - vals[0]) >= 0.005
                                                         else (f" ({v - vals[0]:+.2f})" if abs(v - vals[0]) >= 0.005 else ""))
                                          for v in vals[1:]]
            L.append(f"| {far.LABEL[s]} | {label} | " + " | ".join(cells) + " |")
    return L


def fmt_league(league: dict) -> list[str]:
    names = list(league)
    L = ["| Play type | Number | " + " | ".join(names) + " |", "|---|---|" + "---|" * len(names)]
    def numbers(g, i):
        two = g[i, :6]
        z = np.array([two[0], two[1], two[2] + two[3], two[4] + two[5]])
        jump = two[2:].sum()
        out = [(f"share of 2PA at {zn}", z[k] / max(z.sum(), 1e-9)) for k, zn in enumerate(ZONE2)]
        if jump > 0.005 * max(z.sum(), 1e-9):
            out.append(("catch-and-shoot share of 2-pt jumpers", (two[2] + two[4]) / max(jump, 1e-9)))
        out.append(("catch-and-shoot share of 3PA", g[i, 6] / max(g[i, 6:].sum(), 1e-9)))
        out.append(("3PA share of FGA", g[i, 6:].sum() / max(g[i].sum(), 1e-9)))
        return out
    for i, s in enumerate(sz.SLUGS):
        cols = [dict(numbers(league[n], i)) for n in names]
        for label in [x for x, _ in numbers(league[names[0]], i)]:
            vals = [c.get(label, float("nan")) for c in cols]
            if all(v < 0.005 for v in vals):
                continue
            L.append(f"| {far.LABEL[s]} | {label} | " + " | ".join(f"{v:.2f}" for v in vals) + " |")
    return L


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seasons", nargs="+", default=SEASONS)
    parser.add_argument("--workers", type=int, default=12)
    args = parser.parse_args()
    seasons = args.seasons
    base = copy.deepcopy(sz.ZONE_TABLE)
    theta0 = to_vector(base)

    rows, real = real_rows(seasons)
    rates = season_rates(seasons)
    print(f"[INFO] {len(rows)} player-seasons, {len(PARAMS)} numbers", flush=True)

    with Pool(args.workers) as pool:
        run = Runner(pool, seasons, rates, rows, args.workers)
        A0 = run(base)
        s0 = score(A0, real)
        print(f"[INFO] Current table: {s0:.3%}", flush=True)
        J = jacobian(run, theta0, base, A0)

        # weight: fit on one half of the players, score the other, both ways (approximation)
        half = np.array([int(hashlib.md5(str(pid).encode()).hexdigest(), 16) % 2 for _, pid in rows]) == 0
        held = {}
        for w in WEIGHTS:
            sc = []
            for fit_mask in (half, ~half):
                th = solve(A0, theta0, J, base, real, w, fit_mask, theta0)
                A = A0 + np.einsum("nzp,p->nz", J, th - theta0)
                sc.append(score(A, real, ~fit_mask))
            held[w] = float(np.mean(sc))
            print(f"[INFO] weight {w:.2g}: held-out {held[w]:.4%}", flush=True)
        best = min(held.values())
        good = [w for w, v in held.items() if v <= best * (1 + TOL)]
        ends = {"Smallest changes": max(good), "Largest changes": min(good)}

        results = {}
        for name, w in ends.items():
            th, A, log = fit_full(run, J, theta0, A0, base, real, w)
            gap = np.abs(A.sum(axis=1) - real["ast"].sum(axis=1)) / np.maximum(real["ast"].sum(axis=1), 1)
            era = {}
            for fit_name, fit_seasons in (("2013-14 to 2018-19", EARLY), ("2019-20 to 2025-26", LATE)):
                fm = np.isin(real["season"], fit_seasons)
                if not fm.any() or fm.all():
                    continue
                th_e, A_e, _ = fit_full(run, J, theta0, A0, base, real, w, fm)
                era[fit_name] = {"early": score(A_e, real, np.isin(real["season"], EARLY)),
                                 "late": score(A_e, real, np.isin(real["season"], LATE))}
            results[name] = {"weight": w, "theta": th, "table": to_table(th, base), "score": score(A, real),
                             "score_close": score(A, real, gap <= 0.2), "log": log, "era": era,
                             "early": score(A, real, np.isin(real["season"], EARLY)),
                             "late": score(A, real, np.isin(real["season"], LATE)), "cost": cost(th, base)}
        gap0 = np.abs(A0.sum(axis=1) - real["ast"].sum(axis=1)) / np.maximum(real["ast"].sum(axis=1), 1)
        league = {"Current": run.league(base), **{n: run.league(r["table"]) for n, r in results.items()}}
        with open(os.path.join(CACHE, "results.pkl"), "wb") as f:
            pickle.dump({"base": base, "results": results, "held": held, "league": league}, f)

    L = ["# Fitting the starting zone table\n",
         f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} by `scripts/analysis/fit_starting_table.py`. "
         f"Seasons {seasons[0]} to {seasons[-1]}, {len(rows):,} player-seasons.\n",
         "Score: share of each player's assisted and unassisted makes placed in the wrong zone, averaged, then over "
         "players weighted by FGA (lower is better). Assisted rates fixed (that season and the one before).\n",
         "## Scores\n",
         "| Table | Weight on changes | All players | Players whose expected assisted total is within 20% of the real one | "
         "2013-14 to 2018-19 | 2019-20 to 2025-26 |", "|---|---|---|---|---|---|",
         f"| Current | – | {s0:.2%} | {score(A0, real, gap0 <= 0.2):.2%} | {score(A0, real, np.isin(real['season'], EARLY)):.2%} | "
         f"{score(A0, real, np.isin(real['season'], LATE)):.2%} |"]
    for name, r in results.items():
        L.append(f"| {name} | {r['weight']:.2g} | {r['score']:.2%} | {r['score_close']:.2%} | {r['early']:.2%} | {r['late']:.2%} |")
    L += ["", "## The tables\n", "Changes as a share of the current number (Post-Up's catch-and-shoot share: the change itself).\n"]
    L += fmt_table_rows({"Current": base, **{n: r["table"] for n, r in results.items()}})
    L += ["", "## What the estimate ends up with\n",
          "League totals over every player and season, after each player's grid is scaled to his own totals "
          "(play types, zones, catch-and-shoot vs pull-up, description minimums). This, not the starting table, is "
          "what the context columns show.\n"]
    L += fmt_league(league)
    L += ["", "## Choosing the weight\n",
          "Fit on half the players, scored on the other half, both ways (straight-line approximation). Every weight "
          f"within {TOL:.1%} of the best held-out score is equally good; the two ends of that range are fitted above.\n",
          "| Weight | Held-out score | Within range |", "|---|---|---|"]
    for w, v in held.items():
        L.append(f"| {w:.2g} | {v:.3%} | {'yes' if w in good else ''} |")
    L += ["", "## One table for every season?\n",
          "Each end fitted on one half of the seasons, scored on both halves.\n",
          "| Weight | Fitted on | Score, 2013-14 to 2018-19 | Score, 2019-20 to 2025-26 |", "|---|---|---|---|"]
    for name, r in results.items():
        L.append(f"| {name} | all seasons | {r['early']:.2%} | {r['late']:.2%} |")
        for fit_name, e in r["era"].items():
            L.append(f"| {name} | {fit_name} | {e['early']:.2%} | {e['late']:.2%} |")
    L += ["", "## Rounds\n", "| Weight | Round | Score (full run) | Largest move | Kept |", "|---|---|---|---|---|"]
    for name, r in results.items():
        for rnd, sc, mv, kept in r["log"]:
            L.append(f"| {name} | {rnd} | {sc:.3%} | {mv:.3f} | {'yes' if kept else 'no'} |")
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print(f"[OK] Wrote {OUT_PATH}")


if __name__ == "__main__":
    main()
