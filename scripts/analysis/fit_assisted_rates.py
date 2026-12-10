"""
scripts/analysis/fit_assisted_rates.py

Measures how often makes are assisted, by play type and kind of shot (docs/filling_every_cell_plan.md, 3c).
Used offline only: to check the shot-zone estimate (scripts/calculate/shot_zones.py) against the play-by-play
and to fit its starting table (3d).

NBA.com doesn't say which play type each shot came from, and doesn't split a play type's makes by kind of
shot. The play-by-play names the assister on every make, with its distance. So for each player we take his
estimated makes by play type and cell (shot_zones.player_grid) and find the rates that best explain his
real assisted makes in each zone, over all players and seasons:

    his assisted makes in zone z  =  sum over play types p and cells c in z of  his makes(p, c) x rate(p, c)

Rates (RATES below):
    catch-and-shoot     one rate for every play type (mid-range and threes)
    pull-up             ISO, PnR Ball Handler and Misc together; Post-Up; Handoff; other off-ball play types;
                        Transition
    0-3 ft and 3-10 ft  one rate per play type (the grid doesn't split those shots by dribble)
    Putbacks            0 throughout (tips and putbacks are never assisted)

Each equation is weighted by 1 / (his real makes in the zone + 1), as the spread of a count of assisted
makes grows with the makes. Rates are kept between 0 and 1.

Rates have changed over the seasons (more step-back and pull-up threes off a catch), so each season's
rates come from that season and the ones before it, weighted WINDOW_WEIGHTS (most recent first; the same
weights as the play-type fill's history). How many seasons: we fit on each window ending in one season and
predict the next season's assisted makes by zone; we take the fewest seasons within WINDOW_TOL of the best.

The estimate's split of each play type into kinds depends on the starting table, so we measure the rates
twice: with the current table and with a flat one (every play type but Open Rim and Putbacks starting from
the same zone mix). Also reported: each season on its own; the pooled fit leaving out each team in turn
(players who played for it); one pull-up rate for all off-ball play types, Handoff included; and, for comparison, one rate per play
type for twos and threes, fitted on NBA.com's makes by play type alone (no table).

Fit quality: for players with 100+ assisted and 100+ unassisted makes, the share of his assisted and
unassisted makes placed in the wrong zone (half the sum of absolute differences in zone shares), against
the check in shot_zone_check.py (assisted-type play types vs assisted makes).

Output: docs/assisted_rates_results.md. Grids are cached in scripts/analysis/assisted_rates_cache/.

Usage:
    .venv/Scripts/python.exe scripts/analysis/fit_assisted_rates.py
    .venv/Scripts/python.exe scripts/analysis/fit_assisted_rates.py --seasons 2024-25 2025-26
"""

import argparse
import copy
import io
import os
import pickle
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
from scipy.optimize import lsq_linear

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402
from scripts.stage.shot_distances import exact_distance, zone_index  # noqa: E402

SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20",
           "2020-21", "2021-22", "2022-23", "2023-24", "2024-25", "2025-26"]
CACHE = os.path.join(REPO_ROOT, "scripts", "analysis", "assisted_rates_cache")
OUT_PATH = os.path.join(REPO_ROOT, "docs", "assisted_rates_results.md")
MIN_MAKES = 100
WINDOW_WEIGHTS = (1.0, 0.7, 0.5)    # this season, the one before, two before (config.FILL_HISTORY_WEIGHTS)
WINDOW_TOL = 0.003                  # as for padding: fewest seasons within 0.3% of the best

LABEL = {"iso": "ISO", "prballhandler": "PnR Ball Handler", "postup": "Post-Up", "misc": "Misc",
         "prrollman": "Roll/Pop", "handoff": "Handoff", "spotup": "Spot-Up", "offscreen": "Off-Screen",
         "cut": "Cut", "offrebound": "Putbacks", "transition": "Transition"}
PU_GROUP = {"iso": "pu_onball", "prballhandler": "pu_onball", "misc": "pu_onball", "postup": "pu_postup",
            "prrollman": "pu_offball", "handoff": "pu_offball", "spotup": "pu_offball", "offscreen": "pu_offball",
            "cut": "pu_offball", "transition": "pu_transition"}
CS_CELLS = [2, 4, 6]            # 10-16 cs, 16-3 cs, 3 cs
PU_CELLS = [3, 5, 7]
RIM_CELLS = [0, 1]              # 0-3, 3-10


def rate_names(handoff_own: bool) -> list[str]:
    pu = ["pu_onball", "pu_postup", "pu_offball"] + (["pu_handoff"] if handoff_own else []) + ["pu_transition"]
    return ["cs"] + pu + [f"rim_{s}" for s in sz.SLUGS if s != "offrebound"]


def cell_rate(slug: str, cell: int, handoff_own: bool) -> str | None:
    """Which rate a play type's cell takes (None = 0)."""
    if slug == "offrebound":
        return None
    if cell in CS_CELLS:
        return "cs"
    if cell in PU_CELLS:
        return "pu_handoff" if (handoff_own and slug == "handoff") else PU_GROUP[slug]
    return f"rim_{slug}"


def features(mk: np.ndarray, handoff_own: bool) -> np.ndarray:
    """Zones x rates: his makes in each zone that each rate applies to. mk: play types x cells."""
    names = rate_names(handoff_own)
    X = np.zeros((len(sz.ZONES), len(names)))
    for i, s in enumerate(sz.SLUGS):
        for c in range(len(sz.CELLS)):
            r = cell_rate(s, c, handoff_own)
            if r is not None:
                X[sz.CELL_ZONE[c], names.index(r)] += mk[i, c]
    return X


def flat_table() -> dict:
    avg = np.mean([np.array(v[0]) for s, v in sz.ZONE_TABLE.items() if s not in sz.RIM_ONLY], axis=0)
    return {s: ((v[0] if s in sz.RIM_ONLY else tuple(avg)), v[1], v[2]) for s, v in sz.ZONE_TABLE.items()}


def real_makes(season: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Per shooter: assisted and all makes by zone (distances as in staging), and his teams."""
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    sh = pd.read_parquet(os.path.join(raw, "nba_pbp_shots.parquet"))
    chart_path = os.path.join(raw, "nba_shot_chart.parquet")
    chart = pd.read_parquet(chart_path) if os.path.exists(chart_path) else None
    sh["dist"], _ = exact_distance(sh, chart, season)
    sh["zone"] = zone_index(sh["dist"], sh["three"])
    sh["PLAYER_ID"] = pd.to_numeric(sh["shooter_id"], errors="coerce")
    sh = sh.dropna(subset=["PLAYER_ID"]).astype({"PLAYER_ID": "int64"})
    teams = sh.groupby("PLAYER_ID")["team_id"].agg(lambda t: frozenset(t.astype("int64")))
    m = sh[sh["made"].astype(bool)].copy()
    m["ast"] = m["assist_id"].notna()
    allm = m.groupby(["PLAYER_ID", "zone"]).size().unstack(fill_value=0).reindex(columns=range(5), fill_value=0)
    ast = m[m["ast"]].groupby(["PLAYER_ID", "zone"]).size().unstack(fill_value=0)
    ast = ast.reindex(index=allm.index, columns=range(5), fill_value=0)
    return ast, allm, teams


def grids(season: str, table_name: str) -> dict:
    """{PLAYER_ID: makes grid (play types x cells)} with the given starting table; cached."""
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, f"{season}__{table_name}.pkl")
    if os.path.exists(path):
        with open(path, "rb") as f:
            return pickle.load(f)
    base = copy.deepcopy(sz.ZONE_TABLE)
    sz.ZONE_TABLE = flat_table() if table_name == "flat" else base
    try:
        st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
              .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
        d = sz.inputs_from_staging(st)
        lg = sz.league_numbers(d)
        out = {}
        for pid, fga, fgm, fg3m, share, zfg, trk, mins in sz.player_inputs(d):
            _, mk = sz.player_grid(fga, fgm, fg3m, share, zfg, trk, lg, mins)
            out[int(pid)] = mk
        pt = pd.DataFrame({s: st[f"nba_pt_{s}__FGM"] for s in sz.SLUGS}).fillna(0.0)
        pt3 = pd.DataFrame({s: st[f"nba_pt_{s}__FG3M"] for s in sz.SLUGS}).fillna(0.0)
        res = {"mk": out, "pt_fgm": pt, "pt_fg3m": pt3}
    finally:
        sz.ZONE_TABLE = base
    with open(path, "wb") as f:
        pickle.dump(res, f)
    print(f"[INFO] {season} ({table_name} table): grids for {len(out)} players")
    return res


def assemble(seasons: list[str], table_name: str, handoff_own: bool) -> dict:
    """Stacked arrays over player-seasons: X (n x 5 x rates), y assisted (n x 5), n makes (n x 5)."""
    X, Y, N, S, T, P, A2, A3, Y2, Y3 = [], [], [], [], [], [], [], [], [], []
    for season in seasons:
        g = grids(season, table_name)
        ast, allm, teams = real_makes(season)
        for pid, mk in g["mk"].items():
            if pid not in allm.index:
                continue
            X.append(features(mk, handoff_own))
            Y.append(ast.loc[pid].to_numpy(float))
            N.append(allm.loc[pid].to_numpy(float))
            S.append(season)
            T.append(teams.get(pid, frozenset()))
            P.append(pid)
            f3 = g["pt_fg3m"].loc[pid].to_numpy(float)
            A2.append(g["pt_fgm"].loc[pid].to_numpy(float) - f3)
            A3.append(f3)
            Y2.append(ast.loc[pid, [0, 1, 2, 3]].sum())
            Y3.append(ast.loc[pid, 4])
    return {"X": np.array(X), "y": np.array(Y), "n": np.array(N), "season": np.array(S), "teams": T,
            "pid": np.array(P), "a2": np.array(A2), "a3": np.array(A3), "y2": np.array(Y2), "y3": np.array(Y3),
            "names": rate_names(handoff_own)}


def fit(data: dict, keep: np.ndarray | None = None, row_w: np.ndarray | None = None) -> np.ndarray:
    X, y, n = data["X"], data["y"], data["n"]
    rw = np.ones(len(y)) if row_w is None else row_w
    if keep is not None:
        X, y, n, rw = X[keep], y[keep], n[keep], rw[keep]
    w = np.sqrt(rw)[:, None] / np.sqrt(n + 1.0)
    A = (X * w[:, :, None]).reshape(-1, X.shape[2])
    b = (y * w).reshape(-1)
    used = A.any(axis=0)
    r = np.full(X.shape[2], np.nan)
    r[used] = lsq_linear(A[:, used], b, bounds=(0.0, 1.0)).x
    return r


def window_weights(data: dict, seasons: list[str], last: str, n_seasons: int) -> np.ndarray:
    """Row weights for the window of n_seasons seasons ending in last (0 outside it)."""
    i = seasons.index(last)
    wmap = {seasons[i - k]: WINDOW_WEIGHTS[k] for k in range(n_seasons) if i - k >= 0}
    return np.array([wmap.get(s, 0.0) for s in data["season"]])


def window_test(data: dict, seasons: list[str]) -> dict:
    """Fit on each window ending in a season; error predicting the next season's assisted makes by zone
    (weighted as in fit), summed over target seasons that every window length can reach."""
    out = {}
    targets = seasons[len(WINDOW_WEIGHTS):]
    for k in range(1, len(WINDOW_WEIGHTS) + 1):
        sse, mis = 0.0, []
        for t in targets:
            prev = seasons[seasons.index(t) - 1]
            r = np.nan_to_num(fit(data, None, window_weights(data, seasons, prev, k)))
            m = data["season"] == t
            pred = np.einsum("nzk,k->nz", data["X"][m], r)
            sse += float((((data["y"][m] - pred) ** 2) / (data["n"][m] + 1.0)).sum())
            mis.append(misplaced(pred, data["y"][m], data["n"][m]))
        out[k] = {"sse": sse, "mis": tuple(np.mean(mis, axis=0))}
    best = min(v["sse"] for v in out.values())
    chosen = min(k for k, v in out.items() if v["sse"] <= best * (1 + WINDOW_TOL))
    return {"by_k": out, "chosen": chosen, "targets": targets}


def fit_by_play_type(data: dict, keep: np.ndarray | None = None) -> tuple[np.ndarray, np.ndarray]:
    """For comparison: one rate per play type for twos and threes, from NBA.com's makes by play type."""
    out = []
    for a, yv in ((data["a2"], data["y2"]), (data["a3"], data["y3"])):
        if keep is not None:
            a, yv = a[keep], yv[keep]
        w = 1.0 / np.sqrt(a.sum(axis=1) + 1.0)
        r = np.zeros(a.shape[1])
        free = np.array([s != "offrebound" for s in sz.SLUGS]) & (a.sum(axis=0) > 0)
        r[free] = lsq_linear(a[:, free] * w[:, None], yv * w, bounds=(0.0, 1.0)).x
        out.append(r)
    return out[0], out[1]


def misplaced(pred_a: np.ndarray, y: np.ndarray, n: np.ndarray) -> tuple[float, float]:
    """Share of assisted and unassisted makes in the wrong zone, players with MIN_MAKES+ of each."""
    pred_u, yu = n - pred_a, n - y
    ok = (y.sum(axis=1) >= MIN_MAKES) & (yu.sum(axis=1) >= MIN_MAKES)
    norm = lambda x: x / np.maximum(x.sum(axis=1, keepdims=True), 1e-9)  # noqa: E731
    return tuple(float(np.abs(norm(p[ok]) - norm(r[ok])).sum(axis=1).mean() / 2)
                 for p, r in ((pred_a, y), (np.clip(pred_u, 0, None), yu)))


def group_prediction(data: dict, season_grids: dict) -> np.ndarray:
    """The current check: makes in the assisted-type play types count as assisted, all others not."""
    assisted = [sz.SLUGS.index(s) for s in ("spotup", "offscreen", "prrollman", "handoff", "cut")]
    out = []
    for s, pid in zip(data["season"], data["pid"]):
        mk = season_grids[s]["mk"][pid]
        z = np.zeros(5)
        for c in range(len(sz.CELLS)):
            z[sz.CELL_ZONE[c]] += mk[assisted, c].sum()
        out.append(z)
    return np.array(out)


def fmt(x: float) -> str:
    return "–" if np.isnan(x) else f"{x:.2f}"


def write_doc(res: dict) -> None:
    names = res["names"]
    L = ["# Assisted rates by play type and kind of shot\n",
         f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} by "
         "`scripts/analysis/fit_assisted_rates.py`. Seasons " + f"{res['seasons'][0]} to {res['seasons'][-1]}, "
         f"{res['n']:,} player-seasons.\n",
         "Share of makes that are assisted, fitted over all players: his real assisted makes in each zone against "
         "his estimated makes by play type and cell (`shot_zones.player_grid`). Putbacks are 0 throughout.\n",
         "## Rates\n",
         "| Rate | Current table | Flat table | Lowest, leaving out one team | Highest, leaving out one team |",
         "|---|---|---|---|---|"]
    for i, k in enumerate(names):
        L.append(f"| {res['label'][k]} | {fmt(res['pooled'][i])} | {fmt(res['flat'][i])} | "
                 f"{fmt(res['team_lo'][i])} | {fmt(res['team_hi'][i])} |")
    L += ["", "In the plan's layout (current table):\n",
          "| Kind of shot | ISO, PnR Ball Handler | Post-Up, Misc | Roll/Pop, Handoff, Spot-Up, Off-Screen, Cut | Putbacks | Transition |",
          "|---|---|---|---|---|---|"]
    r = dict(zip(names, res["pooled"]))
    L.append(f"| Catch-and-shoot | {fmt(r['cs'])} | {fmt(r['cs'])} | {fmt(r['cs'])} | 0 | {fmt(r['cs'])} |")
    off = lambda k: fmt(r["pu_handoff"]) if k == "handoff" else fmt(r["pu_offball"])  # noqa: E731
    L.append(f"| Pull-up | {fmt(r['pu_onball'])} | {fmt(r['pu_postup'])}, {fmt(r['pu_onball'])} | "
             f"{', '.join(off(k) for k in ['prrollman', 'handoff', 'spotup', 'offscreen', 'cut'])} | 0 | "
             f"{fmt(r['pu_transition'])} |")
    rim = lambda ss: ", ".join(fmt(r[f"rim_{s}"]) for s in ss)  # noqa: E731
    L.append(f"| 0-10 ft | {rim(['iso', 'prballhandler'])} | {rim(['postup', 'misc'])} | "
             f"{rim(['prrollman', 'handoff', 'spotup', 'offscreen', 'cut'])} | 0 | {rim(['transition'])} |")
    L += ["", "## Handoff's pull-ups\n",
          f"Handoff pull-ups have a rate of their own: {fmt(r['pu_handoff'])}, against {fmt(r['pu_offball'])} for other "
          f"off-ball pull-ups. With one rate for all off-ball pull-ups it would be {fmt(res['one_offball'])}.\n",
          "## How many seasons to use\n",
          f"Fit on the seasons up to and including one season (weights {', '.join(str(w) for w in WINDOW_WEIGHTS)}, "
          f"most recent first); predict the next season's assisted makes by zone, for next seasons "
          f"{res['window']['targets'][0]} to {res['window']['targets'][-1]}. Error: weighted squared error, as in the "
          f"fit. Misplaced: as below, averaged over those seasons. We use the fewest seasons within {WINDOW_TOL:.1%} "
          f"of the lowest error: {res['window']['chosen']}.\n",
          "| Seasons | Error | vs lowest | Assisted misplaced | Unassisted misplaced |", "|---|---|---|---|---|"]
    lo = min(v["sse"] for v in res["window"]["by_k"].values())
    for k, v in res["window"]["by_k"].items():
        L.append(f"| {k} | {v['sse']:.1f} | {v['sse'] / lo - 1:+.1%} | {v['mis'][0]:.1%} | {v['mis'][1]:.1%} |")
    L += ["", f"## Rates used for each season (that season and the {res['window']['chosen'] - 1} before it, current "
          "table)\n",
          "| Rate | " + " | ".join(res["seasons"]) + " |", "|---|" + "---|" * len(res["seasons"])]
    for i, k in enumerate(names):
        L.append(f"| {res['label'][k]} | " + " | ".join(fmt(res['windowed'][s][i]) for s in res["seasons"]) + " |")
    L += ["", "## Each season on its own (current table)\n",
          "| Rate | " + " | ".join(res["seasons"]) + " |", "|---|" + "---|" * len(res["seasons"])]
    for i, k in enumerate(names):
        L.append(f"| {res['label'][k]} | " + " | ".join(fmt(res['by_season'][s][i]) for s in res["seasons"]) + " |")
    L += ["", "## How well each way of counting explains assisted makes by zone\n",
          f"Players with {MIN_MAKES}+ assisted and {MIN_MAKES}+ unassisted makes; share of each group's makes "
          "placed in the wrong zone (lower is better).\n",
          "| Way of counting | Assisted | Unassisted |", "|---|---|---|"]
    for k, (a, u) in res["quality"].items():
        L.append(f"| {k} | {a:.1%} | {u:.1%} |")
    L += ["", "## One rate per play type (no table), for comparison\n",
          "| Play type | Twos | Threes |", "|---|---|---|"]
    for i, s in enumerate(sz.SLUGS):
        L.append(f"| {LABEL[s]} | {res['by_pt'][0][i]:.2f} | {res['by_pt'][1][i]:.2f} |")
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print(f"[OK] Wrote {OUT_PATH}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seasons", nargs="+", default=SEASONS)
    args = parser.parse_args()
    seasons = args.seasons

    data = assemble(seasons, "current", True)
    names = data["names"]
    label = {"cs": "Catch-and-shoot (every play type)", "pu_onball": "Pull-up: ISO, PnR Ball Handler, Misc",
             "pu_postup": "Pull-up: Post-Up", "pu_offball": "Pull-up: off-ball play types",
             "pu_handoff": "Pull-up: Handoff", "pu_transition": "Pull-up: Transition"}
    label.update({f"rim_{s}": f"0-10 ft: {LABEL[s]}" for s in sz.SLUGS})
    pooled = fit(data)
    print("[INFO] Pooled:", dict(zip(names, np.round(pooled, 3))))

    flat = fit(assemble(seasons, "flat", True))
    print("[INFO] Flat table:", dict(zip(names, np.round(flat, 3))))

    by_season = {s: fit(data, data["season"] == s) for s in seasons}
    wt = window_test(data, seasons)
    for k, v in wt["by_k"].items():
        print(f"[INFO] Window of {k} season(s): next-season error {v['sse']:.1f}, misplaced {v['mis'][0]:.1%} / {v['mis'][1]:.1%}")
    windowed = {s: fit(data, None, window_weights(data, seasons, s, wt["chosen"])) for s in seasons}

    all_teams = sorted(set().union(*data["teams"]))
    team_fits = np.array([fit(data, np.array([t not in ts for ts in data["teams"]])) for t in all_teams])
    team_lo, team_hi = np.nanmin(team_fits, axis=0), np.nanmax(team_fits, axis=0)

    d1 = assemble(seasons, "current", False)
    one_offball = float(fit(d1)[d1["names"].index("pu_offball")])

    by_pt = fit_by_play_type(data)
    season_grids = {s: grids(s, "current") for s in seasons}
    quality = {
        "Current check (assisted-type play types count as assisted)": misplaced(group_prediction(data, season_grids),
                                                                                 data["y"], data["n"]),
        "Rates by play type and kind (this fit)": misplaced(np.einsum("nzk,k->nz", data["X"], np.nan_to_num(pooled)),
                                                             data["y"], data["n"]),
    }
    # one rate per play type, applied to every cell of that play type
    pa = []
    for s, pid in zip(data["season"], data["pid"]):
        mk = season_grids[s]["mk"][pid]
        z = np.zeros(5)
        for c in range(len(sz.CELLS)):
            rr = by_pt[1] if c in (6, 7) else by_pt[0]
            z[sz.CELL_ZONE[c]] += (mk[:, c] * rr).sum()
        pa.append(z)
    quality["One rate per play type, twos and threes (no kinds)"] = misplaced(np.array(pa), data["y"], data["n"])
    for k, v in quality.items():
        print(f"[INFO] {k}: assisted {v[0]:.1%}, unassisted {v[1]:.1%}")

    write_doc({"seasons": seasons, "n": len(data["y"]), "names": names, "label": label, "pooled": pooled,
               "flat": flat, "team_lo": team_lo, "team_hi": team_hi, "by_season": by_season,
               "one_offball": one_offball, "quality": quality, "by_pt": by_pt, "window": wt, "windowed": windowed})


if __name__ == "__main__":
    main()
