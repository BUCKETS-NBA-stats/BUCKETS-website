"""
The title baseline (scripts/calculate/title_baseline.py): each regular season's file in assets/data/season-title
(part C, from season_checks.run) and the combined and site files made from them (part E, from
published_checks.run).

Per season (C): the file exists, with the league file's rows and columns plus the Ceiling factor; only the
columns measured against a baseline differ from the league file's (rPC, cORTG, cTS, cPassEff, cPlays); its
sums and rates hold as the league file's do; players with 1,000+ possessions are worth less against it; and
the Ceiling factor is the formula of the two files' Total rPC/75, blank under 250 possessions.
Published (E): the combined file has every season's rows; the site's title files match it (rows and rounded
values) and the regular season's; the regular season's site files carry its Ceiling factor; the colour scales
and all-time peaks exist; and the article's numbers (Kawhi Leonard 2018-19, Trae Young 2019-20) still hold.
"""

import json
import os
import re
from types import SimpleNamespace

import numpy as np
import pandas as pd

from scripts.calculate.config import CEILING_FACTOR_LINE as CF
from scripts.calculate.title_baseline import ceiling_factor

from .core import DATA, Season, check, num, season_csv

BASELINE_COLS = re.compile(r" (rPC|rORTG|rTS|rPE|rPlays)(/(g|36|75))?$")
LOWER_SHARE = 0.99      # players with FULL_POSS+ possessions worth less against the title baseline
FULL_POSS = 1000
COMBINED = os.path.join(DATA, "league-table-combined-title.csv")
KEYS = ["Player", "Year", "Season type", "Tm"]
# The Insights article on teammates: (season, player) -> (title-baseline Total rPC/g, Ceiling factor)
ARTICLE = {("2018-19", "Kawhi Leonard"): (3.45, 110), ("2019-20", "Trae Young"): (2.62, 69)}


def _text(path: str) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)


def season(s: Season):
    """Part C checks of one regular season's title file."""
    from . import season_checks as sc
    key = f"{s.season} title baseline"
    if not os.path.exists(s.title_path):
        check("C", f"{key}: file exists", False, s.title_path)
        return
    t, lg = _text(s.title_path), season_csv(s)
    same_rows = len(t) == len(lg) and (t[["Player", "Tm"]].to_numpy() == lg[["Player", "Tm"]].to_numpy()).all()
    cols = list(t.columns) == list(lg.columns) + ["Ceiling factor"]
    check("C", f"{key}: the league file's rows and columns, plus the Ceiling factor", same_rows and cols,
          [] if same_rows and cols else [f"rows {len(t)} vs {len(lg)}; columns added "
                                         f"{sorted(set(t.columns) - set(lg.columns))}, missing {sorted(set(lg.columns) - set(t.columns))}"])
    if not (same_rows and cols):
        return
    other = [c for c in lg.columns if not BASELINE_COLS.search(c)]
    bad = [c for c in other if not (t[c] == lg[c]).all()]
    check("C", f"{key}: columns not measured against a baseline match the league file", not bad, bad[:10])
    s2 = SimpleNamespace(key=key, season=s.season, playoffs=False)
    sc.sums(s2, t)
    sc.rates(s2, t)
    big = num(lg, "Possessions") >= FULL_POSS
    lower = (num(t, "Total rPC/g") < num(lg, "Total rPC/g"))[big]
    check("C", f"{key}: {LOWER_SHARE:.0%}+ of players with {FULL_POSS:,}+ possessions worth less than against "
               f"the league", not len(lower) or lower.mean() >= LOWER_SHARE,
          [f"{lower.mean():.1%} of {len(lower)}: " + ", ".join(t.loc[lower[~lower].index, "Player"].head(10))])
    want = ceiling_factor(num(t, "Total rPC/75"), num(lg, "Total rPC/75"), num(lg, "Possessions"))
    got = num(t, "Ceiling factor").to_numpy()
    bad = ~(np.isclose(got, want, atol=1e-6) | (np.isnan(got) & np.isnan(want)))
    check("C", f"{key}: Ceiling factor from the two files' Total rPC/75, blank under {CF['MIN_POSS']:,} possessions",
          not bad.any(), t.loc[bad, "Player"].head(10).tolist())


def published(seasons: list[Season]):
    """Part E checks of the title baseline's combined and site files."""
    from .published_checks import _load, same_values
    bsc = _load("build_site_csv", "scripts/site/build_site_csv.py")
    regular = [s for s in seasons if not s.playoffs]
    if not os.path.exists(COMBINED):
        check("E", "Title baseline: combined CSV exists", False, COMBINED)
        return
    full = pd.read_csv(COMBINED, dtype={k: str for k in KEYS}, keep_default_na=False, na_values=[""],
                       low_memory=False, float_precision="round_trip")
    n = {s.season: len(_text(s.title_path)) for s in regular if os.path.exists(s.title_path)}
    got = full["Year"].str.strip().value_counts().to_dict()
    bad = [f"{y}: {got.get(y, 0)} rows, season file {k}" for y, k in n.items() if got.get(y, 0) != k]
    check("E", "Title baseline: combined CSV has every season file's rows", not bad and len(n) == len(regular), bad[:10])

    site = pd.read_csv(os.path.join(DATA, "league-table-site-title.csv"), dtype={k: str for k in KEYS},
                       keep_default_na=False, na_values=[""], low_memory=False)
    rs = pd.read_csv(os.path.join(DATA, "league-table-site.csv"), dtype={k: str for k in KEYS},
                     keep_default_na=False, na_values=[""], low_memory=False)
    ok = len(site) == len(rs) and (site[KEYS].to_numpy() == rs[KEYS].to_numpy()).all()
    check("E", "Title baseline: site file has the regular season's rows, in the same order", ok,
          [] if ok else [f"{len(site)} rows vs {len(rs)}"])
    if ok:
        same_values(bsc, full, site, "Title baseline site file")
        a, b = num(site, "Ceiling factor"), num(rs, "Ceiling factor")
        same = ((a == b) | (a.isna() & b.isna())).all()
        check("E", "Regular season's site file carries the title baseline's Ceiling factor", same,
              [] if same else site.loc[~((a == b) | (a.isna() & b.isna())), "Player"].head(10).tolist())
    site_dir = os.path.join(DATA, "site")
    missing = [s.season for s in regular if not os.path.exists(os.path.join(site_dir, f"{s.season}-title.csv"))]
    check("E", "Title baseline: a site file for every regular season", not missing, missing)
    path = os.path.join(site_dir, "colour-ranges-title.json")
    ranges = json.load(open(path, encoding="utf-8"))["ranges"] if os.path.exists(path) else {}
    check("E", "Title baseline: colour scales, the Ceiling factor's included", "Ceiling factor" in ranges
          and "Total rPC/g" in ranges, path)
    peaks = os.path.join(DATA, "all-time-peaks-title.csv")
    pk = _text(peaks) if os.path.exists(peaks) else pd.DataFrame()
    check("E", "Title baseline: all-time peaks, regular season only", len(pk) > 0 and set(pk["Season type"]) == {"RS"},
          peaks)

    lines = []
    for (yr, player), (rpc, cf) in ARTICLE.items():
        r = full[(full["Year"].str.strip() == yr) & (full["Player"] == player)]
        if len(r) != 1:
            lines.append(f"{player} {yr}: {len(r)} rows")
            continue
        g, c = float(r["Total rPC/g"].iloc[0]), float(r["Ceiling factor"].iloc[0])
        if abs(g - rpc) > 0.01 or abs(c - cf) > 1:
            lines.append(f"{player} {yr}: {g:+.2f} rPC/g (article {rpc:+.2f}), Ceiling factor {c:.0f} (article {cf})")
    check("E", "Title baseline: the article's numbers (Kawhi Leonard 2018-19, Trae Young 2019-20)", not lines, lines)
