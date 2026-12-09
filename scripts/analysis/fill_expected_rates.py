"""
scripts/analysis/fill_expected_rates.py

Fits the two settings for each player's expected plays in the play-type fill
(scripts/stage/fill_playtypes.py, docs/filling_every_cell_plan.md 1a):

1. Position curves for the on-ball play types (ISO, PnR Ball Handler, Post-Up, Misc), the same way
   as EXP_VOLUME_COEFS (scripts/analysis/expected_volume_by_position.py): his plays per offensive
   possession / the season's league rate, a cubic in the Basketball-Reference position index,
   weighted by possessions, players with 600+ possessions, 2013-14 on, pooled.

2. Padding (FILL_PADDING_POSS) per play type, tested the way PADDING_VOLUME (PPPA) was set: predict
   each player's rate (plays per possession) in a season from earlier seasons, padded toward the rate
   for his position with K possessions; RMSE across players, each counted once; the least K whose RMSE
   is within 0.3% of the best. Players: 600+ possessions in the season and in the season before, one
   team in the season predicted (from 2024-25 on NBA.com lists some traded players' stints under one
   team only, so their real rates aren't known). A missing row counts as zero plays (under 10).
   Also: how many earlier seasons to use (1; 2 weighted 1, 0.7; 3 weighted 1, 0.7, 0.5; more seasons
   only if their best RMSE beats one season's by more than 0.3%), leave-recent-out and
   leave-one-season-out checks, and the spread (SD) of the padded rates at each K.

Data: NBA.com's listed play-type rows (raw), possessions from staging (pbp__OffPoss).
Writes docs/fill_padding_results.md and prints the settings for scripts/calculate/config.py.
"""

import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import config as cc                     # noqa: E402
from scripts.stage.fill_playtypes import API_TO_SLUG          # noqa: E402

SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20", "2020-21",
           "2021-22", "2022-23", "2023-24", "2024-25", "2025-26"]
ONBALL = ["iso", "prballhandler", "postup", "misc"]
POSS_MIN_CURVE = 600
POSS_MIN = 600
WEIGHT_OPTIONS = {1: (1.0,), 2: (1.0, 0.7), 3: (1.0, 0.7, 0.5)}
K_GRID = [0, 50, 100, 150, 200, 300, 400, 500, 600, 750, 1000, 1250, 1500, 2000, 2500, 3000, 4000, 5000,
          7500, 10000]
TOLERANCE = 0.003
RECENT = 3          # leave-recent-out: the last RECENT seasons predicted are the test set
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "fill_padding_results.md")


def panel() -> pd.DataFrame:
    rows = []
    for s in SEASONS:
        raw = os.path.join(REPO_ROOT, "assets", "data", "raw", s, "regular")
        pt = pd.read_parquet(os.path.join(raw, "nba_playtypes.parquet"))
        pt["slug"] = pt["PLAY_TYPE"].map(API_TO_SLUG)
        plays = pt.pivot_table(index="PLAYER_ID", columns="slug", values="POSS", aggfunc="sum")
        st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{s}__regular.parquet"),
                             columns=["PLAYER_ID", "pbp__OffPoss"]).dropna().drop_duplicates("PLAYER_ID")
        st["PLAYER_ID"] = st["PLAYER_ID"].astype("int64")
        d = st.set_index("PLAYER_ID").rename(columns={"pbp__OffPoss": "poss"})
        d = d[d["poss"] > 0].join(plays).fillna(0.0)
        pos = pd.read_parquet(os.path.join(raw, "bbref_positions.parquet"))
        pos = pos[pos["is_total"] & pos["PLAYER_ID"].notna()]
        d["position"] = pos.drop_duplicates("PLAYER_ID").set_index(pos["PLAYER_ID"].drop_duplicates().astype("int64"))[
            "position_index"].reindex(d.index).to_numpy() if len(pos) else np.nan
        tg = pd.read_parquet(os.path.join(raw, "nba_player_team_games.parquet"))
        d["teams"] = tg.groupby("PLAYER_ID")["TEAM_ID"].nunique().reindex(d.index).fillna(1)
        d["season"] = s
        rows.append(d.reset_index())
    return pd.concat(rows, ignore_index=True)


LABEL = {"iso": "ISO", "prballhandler": "PnR Ball Handler", "prrollman": "Roll/Pop", "postup": "Post-Up",
         "spotup": "Spot-Up", "handoff": "Handoff", "cut": "Cut", "offscreen": "Off-Screen",
         "offrebound": "Putbacks", "misc": "Misc", "transition": "Transition"}


def write_doc(rows: list[dict]) -> None:
    from datetime import datetime, timezone
    L = [
        "# Padding for expected plays in the play-type fill: results",
        "",
        f"**Generated:** {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC  ",
        "**Script:** `scripts/analysis/fill_expected_rates.py`  ",
        "**Used in:** `scripts/stage/fill_playtypes.py` (config FILL_PADDING_POSS), `docs/filling_every_cell_plan.md` 1a",
        "",
        "Where NBA.com doesn't list a player's play type, staging starts the cell at his expected plays: his rate "
        "per possession from earlier seasons, padded toward the rate for his position with K possessions, times "
        "his possessions. K is chosen the way PADDING_VOLUME (PPPA) was: predict each player's rate in a season "
        "from earlier seasons, take the RMSE across players (each counted once), and choose the least K whose "
        "RMSE is within 0.3% of the best, to keep as much real difference between players as the accuracy allows.",
        "",
        f"**Players:** {POSS_MIN}+ possessions in the season predicted and the season before, one team in the "
        "season predicted, 2014-15 to 2025-26 predicted. Rates are plays per 100 possessions; a missing NBA.com "
        "row counts as zero plays (under 10).",
        "",
        "## How many earlier seasons",
        "",
        "Best RMSE with one earlier season; two (weights 1, 0.7); three (1, 0.7, 0.5). More seasons are used only "
        "when their best RMSE beats one season's by more than 0.3%.",
        "",
        "| Play type | 1 season | 2 seasons | 3 seasons | Used |",
        "|---|---|---|---|---|",
    ]
    for r in rows:
        L.append(f"| {LABEL[r['k']]} | {r['best1']:.3f} | {r['best2']:.3f} | {r['best3']:.3f} | {r['seasons']} |")
    L += [
        "",
        "## Padding",
        "",
        "| Play type | Players | K chosen | Equal range (within 0.3%) | Best K | RMSE, no padding | RMSE at K | "
        "SD, no padding | SD at K | SD at best K |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        L.append(f"| {LABEL[r['k']]} | {r['n']:,} | {r['K']:,} | {r['eq'][0]:,}-{r['eq'][1]:,} | {r['opt']:,} | "
                 f"{r['r0']:.3f} | {r['rK']:.3f} | {r['sd0']:.2f} | {r['sdK']:.2f} | {r['sd_opt']:.2f} |")
    L += [
        "",
        "SD is the spread of the padded rates across players (plays per 100 possessions).",
        "",
        "## Checks",
        "",
        f"Leave-recent-out: K chosen on the seasons before the last {RECENT}, and the best K on the last {RECENT}; "
        "the excess is the chosen K's RMSE over the best on the last seasons. Leave-one-season-out: the range of "
        "K chosen with each season left out, and the chosen K's average excess RMSE on the season left out.",
        "",
        "| Play type | K chosen | Earlier seasons' K | Last seasons' best K | Excess on last seasons | "
        "Leave-one-out K range | Leave-one-out excess |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        L.append(f"| {LABEL[r['k']]} | {r['K']:,} | {r['K_tr']:,} | {r['K_te']:,} | {r['lro']:.2%} | "
                 f"{r['loso_K'][0]:,}-{r['loso_K'][1]:,} | {r['loso_ex']:.2%} |")
    L += [
        "",
        "The leave-one-out excess is measured against each season's own best K, which follows that season's "
        "noise, so it sits above 0.3% even for a well-chosen K. Spot-Up's last seasons favor much more padding "
        "(best K 5,000) because of 2023-24: NBA.com has no spot-up row for 87 one-team players with 600+ "
        "possessions that season (20-45 in other seasons), and a missing row counts as zero plays here, so "
        "those players' real rates look like zero.",
    ]
    with open(RESULTS_DOC, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print(f"[OK] Wrote {RESULTS_DOC}")


def main() -> int:
    p = panel()
    slugs = list(API_TO_SLUG.values())
    lg = {s: p[p["season"] == s][slugs].sum() / p.loc[p["season"] == s, "poss"].sum() for s in SEASONS}
    for k in slugs:
        p[f"lg_{k}"] = p["season"].map(lambda s: lg[s][k])

    # 1. On-ball position curves
    coefs = dict(cc.EXP_VOLUME_COEFS)
    q = p[(p["poss"] >= POSS_MIN_CURVE) & p["position"].notna()]
    print("On-ball position curves (ratio to the league rate by position index 1-5):")
    for k in ONBALL:
        y = (q[k] / q["poss"]) / q[f"lg_{k}"]
        f = np.poly1d(np.polyfit(q["position"], y, 3, w=np.sqrt(q["poss"])))
        coefs[k] = tuple(round(float(c), 6) for c in f.coeffs)
        yhat = f(q["position"])
        r2 = 1 - np.average((y - yhat) ** 2, weights=q["poss"]) / np.average(
            (y - np.average(y, weights=q["poss"])) ** 2, weights=q["poss"])
        print(f"  {k:14s} {coefs[k]}   at 1..5: " + " ".join(f"{f(x):.2f}" for x in range(1, 6))
              + f"   R2 {r2:.2f}")

    # 2. Padding
    by = {s: p[p["season"] == s].set_index("PLAYER_ID") for s in SEASONS}

    def sample(k: str, weights: tuple) -> pd.DataFrame:
        """One row per player-season predicted: his weighted earlier plays and possessions, his rate, the
        position rate. Same players for every weighting: 600+ possessions this season and last."""
        out = []
        for i, s in enumerate(SEASONS[1:], start=1):
            t = by[s]
            prev = by[SEASONS[i - 1]]
            t = t[(t["teams"] == 1) & (t["poss"] >= POSS_MIN)
                  & (prev["poss"].reindex(t.index).fillna(0) >= POSS_MIN)]
            hp = pd.Series(0.0, index=t.index)
            hq = pd.Series(0.0, index=t.index)
            for j, wt in enumerate(weights, start=1):
                if i - j < 0:
                    break
                pr = by[SEASONS[i - j]]
                hp += wt * pr[k].reindex(t.index).fillna(0.0)
                hq += wt * pr["poss"].reindex(t.index).fillna(0.0)
            ratio = np.poly1d(coefs[k])(t["position"].to_numpy(float))
            ratio = np.where(t["position"].notna(), np.clip(ratio, cc.EXP_RATIO_FLOOR, None), 1.0)
            out.append(pd.DataFrame({"season": s, "hp": hp, "hq": hq, "y": t[k] / t["poss"],
                                     "pr": ratio * t[f"lg_{k}"]}))
        return pd.concat(out)

    def rmse(d: pd.DataFrame, K: float) -> float:
        pred = (d["hp"] + K * d["pr"]) / (d["hq"] + K)
        return float(100 * np.sqrt(((d["y"] - pred) ** 2).mean()))

    def sd(d: pd.DataFrame, K: float) -> float:
        return float(100 * ((d["hp"] + K * d["pr"]) / (d["hq"] + K)).std())

    def lightest(d: pd.DataFrame) -> tuple[float, dict]:
        r = {K: rmse(d, K) for K in K_GRID}
        best = min(r.values())
        return min(K for K in K_GRID if r[K] <= best * (1 + TOLERANCE)), r

    chosen, n_seasons, rows = {}, {}, []
    for k in slugs:
        res = {n: (sample(k, w),) for n, w in WEIGHT_OPTIONS.items()}
        res = {n: (d, *lightest(d)) for n, (d,) in res.items()}
        best1 = min(res[1][2].values())
        n_use = 1
        for n in (2, 3):
            if min(res[n][2].values()) < best1 * (1 - TOLERANCE) and min(res[n][2].values()) < min(res[n_use][2].values()):
                n_use = n
        d, K, r = res[n_use]
        best = min(r.values())
        eq = [x for x in K_GRID if r[x] <= best * (1 + TOLERANCE)]
        # leave-recent-out
        recent = SEASONS[-RECENT:]
        K_tr, _ = lightest(d[~d["season"].isin(recent)])
        te = d[d["season"].isin(recent)]
        r_te = {x: rmse(te, x) for x in K_GRID}
        lro_excess = r_te[K] / min(r_te.values()) - 1
        K_te = min(r_te, key=r_te.get)
        # leave-one-season-out: each fold's lightest K, and K's held-out error vs the best K per fold
        fold_K, excess = [], []
        for s in d["season"].unique():
            fold_K.append(lightest(d[d["season"] != s])[0])
            h = {x: rmse(d[d["season"] == s], x) for x in K_GRID}
            excess.append(h[K] / min(h.values()) - 1)
        chosen[k], n_seasons[k] = K, n_use
        rows.append({"k": k, "n": len(d), "seasons": n_use,
                     "best1": best1, "best2": min(res[2][2].values()), "best3": min(res[3][2].values()),
                     "K": K, "eq": (min(eq), max(eq)), "opt": min(r, key=r.get),
                     "r0": r[0], "rK": r[K], "rbest": best, "sd0": sd(d, 0), "sdK": sd(d, K),
                     "sd_opt": sd(d, min(r, key=r.get)), "K_tr": K_tr, "K_te": K_te, "lro": lro_excess,
                     "loso_K": (min(fold_K), max(fold_K)), "loso_ex": float(np.mean(excess))})
        print(f"  {k:14s} seasons {n_use}  K {K:>5}  equal range {min(eq)}-{max(eq)}  RMSE {r[0]:.3f} -> {r[K]:.3f}"
              f"  SD {sd(d, 0):.2f} -> {sd(d, K):.2f}")

    write_doc(rows)
    print("\nFILL_ONBALL_COEFS = {")
    for k in ONBALL:
        print(f'    "{k}": {coefs[k]},')
    print("}\nFILL_PADDING_POSS = {")
    for k in slugs:
        print(f'    "{k}": {chosen[k]:.0f},')
    print("}\nseasons:", n_seasons)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
