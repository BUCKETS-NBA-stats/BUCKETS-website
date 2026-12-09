"""
scripts/analysis/shot_zone_sensitivity.py

How much the shot-zone columns by context depend on the starting table (ZONE_TABLE in
scripts/calculate/shot_zones.py).

We redo the estimate with changed starting tables and compare each player's zone shares by context
with the estimate from the real table:
    random    N_DRAWS tables: each two-point zone share times a random factor (typical change about
              +/-30%), shares rescaled to 1; off-ball catch-and-shoot shares moved by up to +/-0.15.
              The basketball rules stay (on-ball play types never catch and shoot; cuts and putbacks
              have no mid-range).
    flat      every play type starts from the same zone mix (the league average of the table).
For each, the share of each context's shots that move to another zone (half the sum of absolute
changes in zone shares), median and 90th percentile over players with 100+ FGA in the context, and,
where per-shot data exist (from XFG_FIRST_SEASON on), the check of scripts/analysis/shot_zone_check.py.

Output: docs/shot_zone_sensitivity_results.md
Analysis only. Does NOT modify the pipeline.

Usage:
    .venv/Scripts/python.exe scripts/analysis/shot_zone_sensitivity.py --season 2025-26 --season-type "Regular Season"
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

CONTEXTS = {
    "On-ball": ["iso", "prballhandler", "postup", "misc"],
    "Off-ball: Partner": ["prrollman", "handoff"],
    "Off-ball: Space": ["spotup", "offscreen"],
    "Off-ball: Crash": ["cut", "offrebound"],
    "Transition": ["transition"],
}
ON_BALL = CONTEXTS["On-ball"]
N_DRAWS = 10
MIN_FGA = 100
ASSISTED = ["spotup", "offscreen", "prrollman", "handoff", "cut"]
UNASSISTED = ["iso", "prballhandler", "postup", "misc", "offrebound"]
OUT_PATH = os.path.join(REPO_ROOT, "docs", "shot_zone_sensitivity_results.md")


def random_table(rng: np.random.Generator) -> dict:
    t = {}
    for s, (twos, cs2, cs3) in sz.ZONE_TABLE.items():
        z = np.array(twos) * np.exp(rng.normal(0, 0.3, 4))
        z = z / z.sum()
        if s not in ON_BALL and s not in sz.RIM_ONLY:
            cs2 = float(np.clip(cs2 + rng.uniform(-0.15, 0.15), 0, 1))
            cs3 = float(np.clip(cs3 + rng.uniform(-0.15, 0.15), 0, 1))
        t[s] = (tuple(z), cs2, cs3)
    return t


def flat_table() -> dict:
    avg = np.mean([np.array(v[0]) for s, v in sz.ZONE_TABLE.items() if s not in sz.RIM_ONLY], axis=0)
    return {s: ((v[0] if s in sz.RIM_ONLY else tuple(avg)), v[1], v[2]) for s, v in sz.ZONE_TABLE.items()}


def shares(est: dict) -> dict[str, tuple[pd.DataFrame, pd.Series]]:
    out = {}
    for ctx, slugs in CONTEXTS.items():
        a = est["att"].loc[:, slugs].T.groupby(level=1).sum().T[sz.ZONES]
        out[ctx] = (a.div(a.sum(axis=1), axis=0), a.sum(axis=1))
    return out


def check(est: dict, real: tuple[pd.DataFrame, pd.DataFrame] | None) -> tuple[float, float] | None:
    if real is None:
        return None
    ra, ru = real
    mk = est["mk"]
    ea = mk.loc[:, ASSISTED].T.groupby(level=1).sum().T[sz.ZONES]
    eu = mk.loc[:, UNASSISTED].T.groupby(level=1).sum().T[sz.ZONES]
    ids = ea.index.intersection(ra.index).intersection(ru.index)
    ids = ids[(ra.loc[ids].sum(axis=1) >= 100) & (ru.loc[ids].sum(axis=1) >= 100)]
    norm = lambda x: x.div(x.sum(axis=1), axis=0)  # noqa: E731
    return tuple(float((norm(e.loc[ids]) - norm(a.loc[ids])).abs().sum(axis=1).mean() / 2)
                 for e, a in ((ea, ra), (eu, ru)))


def real_makes(season: str, slug: str):
    path = os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug, "nba_shot_quality.parquet")
    if not os.path.exists(path):
        return None
    sh = pd.read_parquet(path)
    sh = sh[sh["made"] == 1].copy()
    dist = sh["shot_distance"]
    sh["zone"] = np.select([sh["three"], dist < 3, dist < 10, dist < 16],
                           ["3PT", "0-3 ft", "3-10 ft", "10-16 ft"], "16 ft-3PT")
    sh["ast"] = sh["assist_id"].notna()
    real = (sh.pivot_table(index=["shooter_id", "ast"], columns="zone", values="made", aggfunc="sum", fill_value=0)
            .reindex(columns=sz.ZONES, fill_value=0))
    return real.xs(True, level="ast"), real.xs(False, level="ast")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True)
    parser.add_argument("--season-type", required=True)
    args = parser.parse_args()
    slug = "regular" if args.season_type == "Regular Season" else "playoffs"

    st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{args.season}__{slug}.parquet"))
          .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
    d = sz.inputs_from_staging(st)
    real = real_makes(args.season, slug)
    base_table = copy.deepcopy(sz.ZONE_TABLE)

    base = sz.estimate(d)
    base_sh = shares(base)
    rows = [("Real table", None, check(base, real))]
    rng = np.random.default_rng(0)
    runs = [("Flat table", flat_table())] + [(f"Random table {i + 1}", random_table(rng)) for i in range(N_DRAWS)]
    for label, table in runs:
        sz.ZONE_TABLE = table
        est = sz.estimate(d)
        sz.ZONE_TABLE = base_table
        moved = {}
        for ctx, (sh0, n) in base_sh.items():
            sh1 = shares(est)[ctx][0]
            m = ((sh1 - sh0).abs().sum(axis=1) / 2)[n >= MIN_FGA]
            moved[ctx] = (float(m.median()), float(m.quantile(0.9)))
        rows.append((label, moved, check(est, real)))
        print(f"[OK]   {label}")

    lines = [
        "# Shot zones: how much the starting table matters",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d')} by `scripts/analysis/shot_zone_sensitivity.py`, "
        f"{args.season} {args.season_type}.",
        "",
        f"Share of each context's shots that move to another zone when the starting table changes "
        f"(median / 90th percentile over players with {MIN_FGA}+ FGA in the context).",
        "",
        "| Table | " + " | ".join(CONTEXTS) + " | Check: assisted / unassisted makes misplaced |",
        "|---|" + "---|" * (len(CONTEXTS) + 1),
    ]
    for label, moved, chk in rows:
        cells = [f"{moved[c][0]:.1%} / {moved[c][1]:.1%}" for c in CONTEXTS] if moved else ["–"] * len(CONTEXTS)
        ck = f"{chk[0]:.1%} / {chk[1]:.1%}" if chk else "–"
        lines.append(f"| {label} | " + " | ".join(cells) + f" | {ck} |")
    rnd = [r for r in rows if r[0].startswith("Random")]
    lines += [
        "",
        "Average over the random tables: " + ", ".join(
            f"{c} {np.mean([r[1][c][0] for r in rnd]):.1%}" for c in CONTEXTS) + " (median shots moved).",
        "",
    ]
    tmp = OUT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))
    os.replace(tmp, OUT_PATH)
    print(f"[OK] Written: {OUT_PATH}")


if __name__ == "__main__":
    main()
