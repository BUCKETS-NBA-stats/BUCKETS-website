"""
scripts/analysis/fit_shot_zone_table.py

Fits the two-point zone shares of the starting table (ZONE_TABLE in scripts/calculate/shot_zones.py)
to NBA.com's per-shot data, then tests the fitted table on another season.

NBA.com's per-shot data has no play types, but it shows three groups we can line up with ours:
    fast break      shots tagged "fastbreak" (attempts)         vs our Transition attempts
    assisted        made, assisted, not fast break               vs our Spot-Up, Off-Screen, Roll and Pop,
                                                                    Handoffs, Open Rim makes
    unassisted      made, unassisted, not fast break             vs our ISO, PNRBH, Post-UP, Misc, Putbacks makes
For each player and group: the share of shots placed in the wrong zone (half the sum of absolute
differences in zone shares). The fit lowers the average of the three groups' means over players with
enough shots in each (MIN_* below). The groups are close to ours, not the same: NBA.com's fast-break tag
is narrower than the Transition play type, some handoff and spot-up makes are unassisted, and so on.

Only the two-point zone shares are fitted; zeros stay zero (on-ball play types never catch and shoot;
Open Rim and Putbacks have no mid-range). Catch-and-shoot shares don't change where shots land by zone,
so they stay as they are. Search: one share at a time, up or down by a factor, keeping a change when the
average improves; factors 1.3, then 1.15, then 1.07.

Output: docs/shot_zone_table_fit.md (old, flat and fitted tables; fit and test season results).
Analysis only. The fitted table is copied by hand into shot_zones.py.

NBA.com's fast-break tag covers only about 60% of Transition shots (22,800 of 38,400 in 2025-26), the most
rim-heavy ones, so fitting Transition to it pushes Transition toward the rim. --hold transition keeps that row
as it is; --objective assisted,unassisted fits the half-court groups only.

Usage:
    .venv/Scripts/python.exe scripts/analysis/fit_shot_zone_table.py --fit-season 2025-26 --test-season 2026-27
    .venv/Scripts/python.exe scripts/analysis/fit_shot_zone_table.py --fit-season 2025-26 --test-season 2026-27         --hold transition --objective assisted,unassisted
"""

import argparse
import copy
import io
import os
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402

GROUPS = {
    "fast break": ["transition"],
    "assisted": ["spotup", "offscreen", "prrollman", "handoff", "cut"],
    "unassisted": ["iso", "prballhandler", "postup", "misc", "offrebound"],
}
FACTORS = (1.3, 1.15, 1.07)
OUT_PATH = os.path.join(REPO_ROOT, "docs", "shot_zone_table_fit.md")
OBJECTIVE = list(GROUPS)  # groups the fit lowers; set from --objective


def load(season: str, min_made: int, min_fb: int):
    st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
          .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
    d = sz.inputs_from_staging(st)
    sh = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", "nba_shot_quality.parquet"))
    dist = sh["shot_distance"]
    sh["zone"] = np.select([sh["three"], dist < 3, dist < 10, dist < 16],
                           ["3PT", "0-3 ft", "3-10 ft", "10-16 ft"], "16 ft-3PT")
    fb = sh["qualifiers"].fillna("").str.contains("fastbreak")
    made = sh["made"] == 1
    ast = sh["assist_id"].notna()

    def tab(mask):
        return (sh[mask].pivot_table(index="shooter_id", columns="zone", values="made", aggfunc="size", fill_value=0)
                .reindex(columns=sz.ZONES, fill_value=0))

    real = {"fast break": tab(fb), "assisted": tab(made & ast & ~fb), "unassisted": tab(made & ~ast & ~fb)}
    mins = {"fast break": min_fb, "assisted": min_made, "unassisted": min_made}
    ids = {g: r.index[r.sum(axis=1) >= mins[g]].intersection(d.index) for g, r in real.items()}
    keep = sorted(set().union(*ids.values()))
    return d, real, ids, keep, st


def score(d, real, ids, keep, table) -> dict[str, float]:
    base = copy.deepcopy(sz.ZONE_TABLE)
    sz.ZONE_TABLE = table
    try:
        lg = sz.league_numbers(d)
        zone_of_cell = np.zeros((len(sz.CELLS), len(sz.ZONES)))
        zone_of_cell[np.arange(len(sz.CELLS)), sz.CELL_ZONE] = 1.0
        att, mk = {}, {}
        for pid, fga, fgm, fg3m, share, zone_fg, trk, mins in sz.player_inputs(d.loc[keep]):
            a, m = sz.player_grid(fga, fgm, fg3m, share, zone_fg, trk, lg, mins)
            att[pid], mk[pid] = a @ zone_of_cell, m @ zone_of_cell
    finally:
        sz.ZONE_TABLE = base
    out = {}
    for g, slugs in GROUPS.items():
        rows = [sz.SLUGS.index(s) for s in slugs]
        src = att if g == "fast break" else mk
        e = pd.DataFrame({p: src[p][rows].sum(axis=0) for p in ids[g] if p in src}, index=sz.ZONES).T
        r = real[g].loc[e.index]
        e = e.div(e.sum(axis=1), axis=0)
        r = r.div(r.sum(axis=1), axis=0)
        ok = e.notna().all(axis=1)
        out[g] = float((e[ok] - r[ok]).abs().sum(axis=1).mean() / 2)
    out["average"] = float(np.mean([out[g] for g in OBJECTIVE]))
    return out


def with_share(table: dict, slug: str, z: int, factor: float) -> dict:
    t = copy.deepcopy(table)
    twos, cs2, cs3 = t[slug]
    x = np.array(twos, dtype=float)
    x[z] *= factor
    t[slug] = (tuple(x / x.sum()), cs2, cs3)
    return t


def flat_table() -> dict:
    avg = np.mean([np.array(v[0]) for s, v in sz.ZONE_TABLE.items() if s not in sz.RIM_ONLY], axis=0)
    return {s: ((v[0] if s in sz.RIM_ONLY else tuple(avg)), v[1], v[2]) for s, v in sz.ZONE_TABLE.items()}


def fmt(r: dict) -> str:
    return " | ".join(f"{r[g]:.1%}" for g in list(GROUPS) + ["average"])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fit-season", required=True)
    parser.add_argument("--test-season", required=True)
    parser.add_argument("--hold", default="", help="comma-separated play types kept as they are")
    parser.add_argument("--objective", default=",".join(GROUPS), help="comma-separated groups the fit lowers")
    args = parser.parse_args()
    global OBJECTIVE
    OBJECTIVE = [g.strip() for g in args.objective.split(",") if g.strip()]
    hold = {h.strip() for h in args.hold.split(",") if h.strip()}
    print(f"[INFO] objective: {OBJECTIVE}; held: {sorted(hold) or 'none'}")

    fit = load(args.fit_season, 50, 30)
    test = load(args.test_season, 25, 15)
    print(f"[INFO] fit {args.fit_season}: " + ", ".join(f"{g} {len(i)}" for g, i in fit[2].items()) + " players")
    print(f"[INFO] test {args.test_season}: " + ", ".join(f"{g} {len(i)}" for g, i in test[2].items()) + " players")

    table = copy.deepcopy(sz.ZONE_TABLE)
    best = score(*fit[:4], table)
    print(f"[INFO] start: {fmt(best)}")
    for factor in FACTORS:
        improved = True
        while improved:
            improved = False
            for s in [x for x in sz.SLUGS if x not in hold]:
                for z in range(4):
                    if table[s][0][z] <= 0:
                        continue
                    for f in (factor, 1 / factor):
                        cand = with_share(table, s, z, f)
                        r = score(*fit[:4], cand)
                        if r["average"] < best["average"] - 1e-5:
                            table, best, improved = cand, r, True
                            print(f"[OK]   x{f:.3f} {s} {sz.ZONES[z]}: {fmt(best)}")
                            break
    results = {}
    for label, t in (("Hand-built table", sz.ZONE_TABLE), ("Flat table", flat_table()), ("Fitted table", table)):
        results[label] = (score(*fit[:4], t), score(*test[:4], t))
        print(f"[OK] {label}: fit {fmt(results[label][0])}; test {fmt(results[label][1])}")

    lines = [
        "# Shot zones: starting table fitted to per-shot data",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d')} by `scripts/analysis/fit_shot_zone_table.py`. "
        f"Fitted on {args.fit_season}, tested on {args.test_season}. "
        f"The fit lowers the average over: {', '.join(OBJECTIVE)}. "
        f"Kept as they are: {', '.join(sorted(hold)) or 'none'}.",
        "",
        "Share of shots in the wrong zone, averaged over players (fast break: attempts; assisted and unassisted: makes). "
        "The Average column covers the groups the fit lowers.",
        "",
        "| Table | Season | Fast break | Assisted | Unassisted | Average |",
        "|---|---|---|---|---|---|",
    ]
    for label, (rf, rt) in results.items():
        lines.append(f"| {label} | {args.fit_season} (fit) | {fmt(rf)} |")
        lines.append(f"| {label} | {args.test_season} (test) | {fmt(rt)} |")
    lines += ["", "## Two-point zone shares (0-3, 3-10, 10-16, 16 ft-3PT)", "",
              "| Play type | Hand-built | Fitted |", "|---|---|---|"]
    for s in sz.SLUGS:
        o = ", ".join(f"{x:.2f}" for x in sz.ZONE_TABLE[s][0])
        n = ", ".join(f"{x:.2f}" for x in table[s][0])
        lines.append(f"| {s} | {o} | {n} |")
    lines += ["", "```python"] + [f'    "{s}": (({", ".join(f"{x:.2f}" for x in table[s][0])}), '
                                  f'{table[s][1]:.2f}, {table[s][2]:.2f}),' for s in sz.SLUGS] + ["```", ""]
    tmp = OUT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))
    os.replace(tmp, OUT_PATH)
    print(f"[OK] Written: {OUT_PATH}")


if __name__ == "__main__":
    main()
