"""
scripts/analysis/fit_shot_zone_blend.py

Sizes the two guess errors in the 3PA blend of scripts/calculate/shot_zones.py (TAU_3PCT, TAU_2PCT).

For each player and play type we estimate 3PA two ways:
    a = his makes there / his 3P% on each kind of three (over all play types)
    b = FGA - 2PM / the 2P% expected from the table's zone mix at his zone FG%
Each can be off through luck (how many attempts a given number of makes takes) and through the
percentage it uses not being his real one in that play type. If luck were all, a - b would be about
as far apart as luck alone puts them. The extra distance is guess error:

    (a - b)^2  ~  luck_a + luck_b + (lev_a x TAU_3PCT)^2 + (lev_b x TAU_2PCT)^2

lev_a = how much a moves per point of 3P% (makes / 3P%^2), lev_b the same for b. Play types with many
threes and few twos pin down TAU_3PCT; those with many twos and few threes pin down TAU_2PCT.
Fitted by weighted least squares with both terms kept at zero or above, each row weighted by
1 / (its expected (a - b)^2)^2, repeated until the weights settle.

Data: staging parquets, regular season, 2013-14 to 2025-26; play types with 10+ FGA and at least one
make; Open Rim and Putbacks left out (they use a only).

Output: docs/shot_zone_blend_results.md
Analysis only. The fitted values are copied by hand into shot_zones.py.
"""

import io
import os
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
from scipy.optimize import nnls

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate import shot_zones as sz  # noqa: E402

SEASONS = [f"{y}-{(y + 1) % 100:02d}" for y in range(2013, 2026)]
OUT_PATH = os.path.join(REPO_ROOT, "docs", "shot_zone_blend_results.md")
MIN_FGA = 10


def rows_for_season(season: str) -> tuple[pd.DataFrame, np.ndarray]:
    st = (pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
          .drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"))
    d = sz.inputs_from_staging(st)
    lg = sz.league_numbers(d)
    out = []
    for pid, fga, fgm, fg3m, share, zone_fg, trk, mins in sz.player_inputs(d):
        p3, p2kind = sz.his_pcts(trk, lg)
        mk3 = sz.split_3pm(fg3m, trk, p3)
        v = sz.cell_values(sz.cell_fg(zone_fg, p2kind), lg["fg_factor"])
        e = sz.three_estimates(fga, np.maximum(fgm - fg3m, 0.0), mk3, p3, v)
        for i, s in enumerate(sz.SLUGS):
            if s in sz.RIM_ONLY or fga[i] < MIN_FGA or fgm[i] <= 0:
                continue
            out.append({"season": season, "slug": s, "fga": fga[i], "fg3m": fg3m[i],
                        **{k: float(e[k][i]) for k in ("a", "b", "luck_a", "lev_a", "luck_b", "lev_b")}})
    return pd.DataFrame(out), lg["fg_factor"]


def fit(r: pd.DataFrame) -> np.ndarray:
    y = (r["a"] - r["b"]) ** 2 - r["luck_a"] - r["luck_b"]
    X = np.c_[r["lev_a"] ** 2, r["lev_b"] ** 2]
    tau2 = np.array([0.04 ** 2, 0.08 ** 2])
    for _ in range(20):
        pred = r["luck_a"] + r["luck_b"] + X @ tau2
        w = 1.0 / pred.to_numpy()
        new, _ = nnls(X * w[:, None], y.to_numpy() * w)
        if np.allclose(new, tau2, rtol=1e-4):
            tau2 = new
            break
        tau2 = new
    return np.sqrt(tau2)


def main() -> None:
    parts, factors = [], {}
    for s in SEASONS:
        r, f = rows_for_season(s)
        parts.append(r)
        factors[s] = f
        print(f"[OK]   {s}: {len(r)} player play types")
    r = pd.concat(parts, ignore_index=True)
    tau = fit(r)
    early = fit(r[r["season"] <= "2018-19"])
    late = fit(r[r["season"] >= "2019-20"])
    per_season = {s: fit(r[r["season"] == s]) for s in SEASONS}

    # check: with these, is a - b about as wide as expected?
    var = r["luck_a"] + r["luck_b"] + (r["lev_a"] * tau[0]) ** 2 + (r["lev_b"] * tau[1]) ** 2
    z = (r["a"] - r["b"]) / np.sqrt(var)
    luck_only = (r["a"] - r["b"]) / np.sqrt(r["luck_a"] + r["luck_b"])
    bias = r.assign(d=r["a"] - r["b"]).groupby("slug").apply(
        lambda g: pd.Series({"rows": len(g), "mean a - b": g["d"].mean(), "mean a": g["a"].mean(),
                             "mean b": g["b"].mean()}), include_groups=False)

    print(f"[OK] TAU_3PCT = {tau[0]:.4f}, TAU_2PCT = {tau[1]:.4f}  ({len(r):,} rows)")
    print(f"[OK] spread of (a - b) / expected: {z.std():.2f} with guess error, {luck_only.std():.2f} luck only")

    lines = [
        "# Shot zones: guess errors in the 3PA blend",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d')} by `scripts/analysis/fit_shot_zone_blend.py`.",
        "",
        f"{len(r):,} player play types, {SEASONS[0]} to {SEASONS[-1]}, regular season, {MIN_FGA}+ FGA, "
        "Open Rim and Putbacks left out.",
        "",
        "| | TAU_3PCT | TAU_2PCT |",
        "|---|---|---|",
        f"| All seasons | {tau[0]:.3f} | {tau[1]:.3f} |",
        f"| 2013-14 to 2018-19 | {early[0]:.3f} | {early[1]:.3f} |",
        f"| 2019-20 to 2025-26 | {late[0]:.3f} | {late[1]:.3f} |",
    ]
    lines += [f"| {s} | {v[0]:.3f} | {v[1]:.3f} |" for s, v in per_season.items()]
    lines += [
        "",
        "Gap between the two estimates, in units of its expected size (should be about 1):",
        f"with guess error {z.std():.2f}; luck only {luck_only.std():.2f}.",
        "",
        "## Average gap by play type (3PA)",
        "",
        "| Play type | Rows | Mean a | Mean b | Mean a - b |",
        "|---|---|---|---|---|",
    ]
    for s in sz.SLUGS:
        if s in bias.index:
            b = bias.loc[s]
            lines.append(f"| {s} | {int(b['rows'])} | {b['mean a']:.1f} | {b['mean b']:.1f} | {b['mean a - b']:+.1f} |")
    lines += [
        "",
        "## League 2P% factor by play type (`fg_factor`)",
        "",
        "Each play type's real 2P% over the 2P% its table zone mix gives at each player's zone FG%.",
        "",
        "| Season | " + " | ".join(sz.SLUGS) + " |",
        "|---|" + "---|" * len(sz.SLUGS),
    ]
    lines += [f"| {s} | " + " | ".join(f"{x:.2f}" for x in f) + " |" for s, f in factors.items()]
    lines.append("")

    tmp = OUT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))
    os.replace(tmp, OUT_PATH)
    print(f"[OK] Written: {OUT_PATH}")


if __name__ == "__main__":
    main()
