"""
Part E. Combined and site files: rebuilt from every season each night. The combined master and shot chart
files, the rounded files the website loads (scripts/site/build_site_data.py) and the all-time peaks
(scripts/site/build_peaks.py).
"""

import importlib.util
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd

from .core import CHART_CSV, DATA, MASTER_CSV, REPO_ROOT, Season, chart_csv, check, season_csv

P = "E"
KEYS = ["Player", "Year", "Season type", "Tm"]
SITE = os.path.join(DATA, "site")
# Each season type's suffix, minimum possessions for the Snapshot menus and for the colour scales
SITE_TYPES = [("RS", "", 600, 1000), ("Playoffs", "-playoffs", 150, 300)]


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(REPO_ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run(seasons: list[Season]):
    bm = _load("build_master", "scripts/build_master.py")
    names = bm.load_canonical_name_map(Path(REPO_ROOT, "mappings", "player_aliases.csv"))
    for label, path, read in (("league-table-combined.csv", MASTER_CSV, season_csv),
                              ("shot-chart-combined.csv", CHART_CSV, chart_csv)):
        guarded(f"{label} = the season files stacked", stacked_check, label, path, read, seasons, bm, names)
    guarded("Site files", site_files)
    guarded("All-time peaks", peaks)


def guarded(name, fn, *args):
    """Run one group of checks; an error fails that group only, so the others still run."""
    try:
        fn(*args)
    except Exception as e:  # noqa: BLE001
        check(P, f"{name}: checks ran to the end", False, f"{type(e).__name__}: {e}")


def stacked_check(label, path, read, seasons, bm, names):
    """The combined file is exactly the season files stacked, with each name in its canonical form
    (scripts/build_master.py), sorted by Year, Season type, Player and Tm."""
    if not check(P, f"{label} exists", os.path.exists(path), path):
        return
    got = pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)
    parts = []
    for s in seasons:
        df = read(s).copy()
        df["Player"] = df["Player"].map(bm.clean_display_name)
        df["Player"] = df["Player"].map(bm.make_source_key).map(names).fillna(df["Player"])
        parts.append(df)
    exp = (pd.concat(parts, ignore_index=True)
           .sort_values(["Year", "Season type", "Player", "Tm"], kind="mergesort").reset_index(drop=True))
    lines = []
    if list(got.columns) != list(exp.columns):
        lines.append(f"columns differ: {len(got.columns)} vs {len(exp.columns)} in the season files")
    elif len(got) != len(exp):
        per = (got.groupby(["Year", "Season type"]).size() - exp.groupby(["Year", "Season type"]).size())
        lines.append(f"{len(got)} rows, season files have {len(exp)}")
        lines += [f"{y} {t}: {n:+d} rows" for (y, t), n in per.fillna(-999).astype(int).items() if n]
    else:
        diff = got.to_numpy() != exp.to_numpy()
        for j in np.flatnonzero(diff.any(axis=0)):
            rows = np.flatnonzero(diff[:, j])
            i = rows[0]
            lines.append(f"{exp.columns[j]}: {len(rows)} rows differ, e.g. {exp.at[i, 'Player']} {exp.at[i, 'Year']} "
                         f"{exp.at[i, 'Season type']}: {got.iat[i, j]!r}, season file {exp.iat[i, j]!r}")
    check(P, f"{label} = the season files stacked", not lines, lines)


# ── site files ─────────────────────────────────────────────────────────────────────────────────────────

def _read(path, exact=False):
    return pd.read_csv(path, keep_default_na=False, na_values=[""], dtype={k: str for k in KEYS}, low_memory=False,
                       **({"float_precision": "round_trip"} if exact else {}))


def same_values(bsc, full, site, label):
    """site has full's rows and columns, every number full's rounded by build_site_csv's rules."""
    if not check(P, f"{label} has the full file's rows and columns",
                 list(full.columns) == list(site.columns) and len(full) == len(site)
                 and (full[KEYS].to_numpy() == site[KEYS].to_numpy()).all(),
                 f"{len(site)} rows, {len(site.columns)} columns; full file {len(full)}, {len(full.columns)}"):
        return
    no_rule = [c for c in full.columns if full[c].dtype.kind in "fi" and bsc.digits(c) is None]
    check(P, f"{label}: every numeric column has a rounding rule", not no_rule, no_rule)
    bad = []
    for c in full.columns:
        d = bsc.digits(c)
        if full[c].dtype.kind not in "fi" or d is None:
            if not (full[c].astype(str).to_numpy() == site[c].astype(str).to_numpy()).all():
                bad.append(c)
            continue
        x, y = bsc.round_like_page(full[c].astype(float), d).to_numpy(), site[c].astype(float).to_numpy()
        if (abs(x - y) > 1e-9)[~(pd.isna(x) | pd.isna(y))].any() or (pd.isna(x) != pd.isna(y)).any():
            bad.append(c)
    check(P, f"{label}: values are the full file's, rounded", not bad, [f"column {c}" for c in bad])


def site_files():
    bsc = _load("build_site_csv", "scripts/site/build_site_csv.py")
    bsd = _load("build_site_data", "scripts/site/build_site_data.py")
    ok = os.path.exists(os.path.join(DATA, "league-table-site.csv")) and os.path.isdir(SITE)
    if not check(P, "Site files exist (league-table-site.csv, site/)", ok):
        return
    full_all, fullc_all = _read(MASTER_CSV, exact=True), _read(CHART_CSV, exact=True)
    same = len(full_all) == len(fullc_all) and (full_all[KEYS].to_numpy() == fullc_all[KEYS].to_numpy()).all()
    if not check(P, "Combined shot chart rows match the combined master's", bool(same),
                 f"{len(fullc_all)} vs {len(full_all)} rows"):
        fullc_all = None   # the shot chart's site files can't be compared row by row
    kinds = full_all["Season type"].str.strip()
    check(P, "Every row's season type has site files", set(kinds) <= {k for k, *_ in SITE_TYPES}, sorted(set(kinds)))
    for kind, sfx, snap_min, colour_min in SITE_TYPES:
        rows = (kinds == kind).to_numpy()
        if not rows.any():
            continue
        full = full_all[rows].reset_index(drop=True)
        fullc = fullc_all[rows].reset_index(drop=True) if fullc_all is not None else None
        same_values(bsc, full, _read(os.path.join(DATA, f"league-table-site{sfx}.csv")), f"league-table-site{sfx}.csv")
        # Season files: together, the same rows as the full files
        with open(os.path.join(SITE, f"index{sfx}.json"), encoding="utf-8") as fh:
            index = json.load(fh)
        seasons = sorted(full["Year"].str.strip().unique())
        check(P, f"site/index{sfx}.json lists every season", index["seasons"] == seasons,
              f"{index['seasons']} vs {seasons}")
        missing = [s for s in seasons if not (os.path.exists(os.path.join(SITE, f"{s}{sfx}.csv"))
                                              and os.path.exists(os.path.join(SITE, f"{s}{sfx}-shots.csv")))]
        check(P, f"A season file and a shot chart file for every season ({kind})", not missing, missing)
        if not missing:
            same_values(bsc, full, pd.concat([_read(os.path.join(SITE, f"{s}{sfx}.csv")) for s in seasons],
                                             ignore_index=True), f"site/{{season}}{sfx}.csv, all seasons")
            if fullc is not None:
                same_values(bsc, fullc, pd.concat([_read(os.path.join(SITE, f"{s}{sfx}-shots.csv")) for s in seasons],
                                                  ignore_index=True), f"site/{{season}}{sfx}-shots.csv, all seasons")
        snap = full[bsc.round_like_page(full["Possessions"], 0) >= snap_min]
        exp = {n: sorted(g["Year"].str.strip().unique()) for n, g in snap.groupby("Player")}
        diff = sorted(set(index["players"]) ^ set(exp)) + [n for n in exp if n in index["players"]
                                                           and index["players"][n] != exp[n]]
        check(P, f"site/index{sfx}.json: each player's seasons with {snap_min}+ possessions", not diff,
              [f"player {n}" for n in diff])
        # Colour scales: each column's values over the type's minimum of possessions (as shown), sorted; the
        # scale runs from the value at round(0.02 x (n - 1)) to the one at round(0.98 x (n - 1)); none where
        # they're equal
        with open(os.path.join(SITE, f"colour-ranges{sfx}.json"), encoding="utf-8") as fh:
            cr = json.load(fh)
        check(P, f"colour-ranges{sfx}.json: minimum {colour_min} possessions", cr["min_poss"] == colour_min,
              f"got {cr['min_poss']}")
        poss = bsc.round_like_page(full["Possessions"], 0) >= cr["min_poss"]
        if fullc is None:
            continue   # the colour scales cover both files' columns
        both = pd.concat([full, fullc.drop(columns=KEYS)], axis=1)
        exp = {}
        for c in both.columns:
            if c in KEYS or both[c].dtype.kind not in "fi" or c in ("Games", "Minutes", "Possessions"):
                continue
            v = np.sort(bsc.round_like_page(both.loc[poss, c].astype(float), bsc.digits(c)).dropna().to_numpy())
            if len(v):
                lo = v[int(np.floor(cr["trim"] * (len(v) - 1) + 0.5))]
                hi = v[int(np.floor((1 - cr["trim"]) * (len(v) - 1) + 0.5))]
                if lo < hi:
                    exp[c] = [float(lo), float(hi)]
        diff = sorted(set(exp) ^ set(cr["ranges"])) + [c for c in exp if c in cr["ranges"]
                                                       and np.abs(np.subtract(exp[c], cr["ranges"][c])).max() > 1e-9]
        check(P, f"Colour scales ({kind}): 2nd to 98th percentile of each column over {colour_min:,}+ possession "
                 f"seasons", not diff, [f"column {c}" for c in diff])
        # The Player Snapshot overview's scale (regular season; the playoffs use it too): each column's lowest
        # and highest value (as shown) over the same seasons, and its centre (0 for rPC, the median for usage)
        if sfx:
            continue
        pf = os.path.join(SITE, "overview-scale.json")
        if not check(P, "overview-scale.json exists", os.path.exists(pf)):
            continue
        with open(pf, encoding="utf-8") as fh:
            pc = json.load(fh)
        bad = [] if pc["min_poss"] == colour_min else ["min_poss"]
        if set(pc["ranges"]) != set(bsd.OVERVIEW_COLUMNS):
            bad.append("columns")
        for c in bsd.OVERVIEW_COLUMNS:
            v = np.sort(bsc.round_like_page(both.loc[poss, c].astype(float), bsc.digits(c)).dropna().to_numpy())
            at = lambda q: v[int(np.floor(q * (len(v) - 1) + 0.5))]  # noqa: E731
            e = [v[0], v[-1], 0.0 if "rPC" in c else at(0.5)]
            if c in pc["ranges"] and np.abs(np.subtract(e, pc["ranges"][c])).max() > 1e-9:
                bad.append(c)
        check(P, f"overview-scale.json: each overview column's lowest, highest and centre over {colour_min:,}+ "
                 f"possession seasons", not bad, bad)
        # The end of the Snapshot card's volume bars below Overall: the highest creation usage (as shown) in
        # any build_site_data.VOLUME_COLUMNS column over the same seasons
        top = max(float(bsc.round_like_page(both.loc[poss, c].astype(float), bsc.digits(c)).max())
                  for c in bsd.VOLUME_COLUMNS)
        got = pc.get("volume_top")
        check(P, f"overview-scale.json: volume_top is the highest creation usage in On-ball, Space, Crash, "
                 f"Connect, Transition, Scoring or Playmaking over {colour_min:,}+ possession seasons",
              got is not None and abs(float(got) - top) <= 1e-9,
              f"volume_top {got}, highest {top}")


# ── all-time peaks ─────────────────────────────────────────────────────────────────────────────────────

def peaks():
    """One row per player and season type with his seasons that count (the League table's minimum of
    possessions), best first, and his best span for each span. Top N: his N best seasons by Total rPC/g.
    Stretch N: N such seasons in a row, one year allowed in between (playoffs: only a year he played 2
    playoff games or fewer). Regular season: the seasons' average; playoffs: rPC over games."""
    bsc = _load("build_site_csv", "scripts/site/build_site_csv.py")
    path = os.path.join(DATA, "all-time-peaks.csv")
    if not check(P, "all-time-peaks.csv exists", os.path.exists(path), path):
        return
    pk = pd.read_csv(path, keep_default_na=False, na_values=[""], dtype={"Player": str}, low_memory=False)
    ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=["Player", "Year", "Season type", "Games", "Possessions", "Total rPC/g"],
                     float_precision="round_trip")
    ms["Year"] = ms["Year"].str.strip()
    spans = ["top-1", "top-3", "top-5", "top-7", "stretch-3", "stretch-5", "stretch-7"]
    most = max(int(c.split()[1]) for c in pk.columns if c.startswith("Season ") and c.endswith(" year"))
    for kind, minimum in (("RS", 1000), ("Playoffs", 300)):
        q = ms[(ms["Season type"] == kind) & ms["Total rPC/g"].notna()
               & (bsc.round_like_page(ms["Possessions"], 0) >= minimum)].copy()
        q["yr"] = q["Year"].str[:4].astype(int) + 1
        allk = ms[ms["Season type"] == kind]
        games = {(pl, int(y[:4]) + 1): g for pl, y, g in zip(allk["Player"], allk["Year"], allk["Games"])}
        seas = {pl: g.sort_values("yr") for pl, g in q.groupby("Player")}
        val = ((lambda g: g["Total rPC/g"].mean()) if kind == "RS"
               else (lambda g: (g["Total rPC/g"] * g["Games"]).sum() / g["Games"].sum()))
        got = pk[pk["Season type"] == kind].set_index("Player")
        diff = sorted(set(got.index) ^ set(seas))
        check(P, f"Peaks {kind}: one row per player with a season that counts", got.index.is_unique and not diff,
              [f"player {p}" for p in diff] + ([] if got.index.is_unique else ["players listed twice"]))
        if not len(got):
            continue
        bad = []
        for pl, r in got.iterrows():
            g = seas.get(pl)
            if g is None:
                continue
            best = g.sort_values("Total rPC/g", ascending=False, kind="mergesort")
            v = [r[f"Season {i} rPC/g"] for i in range(1, most + 1)]
            y = [r[f"Season {i} year"] for i in range(1, most + 1)]
            ev = list(bsc.round_like_page(best["Total rPC/g"], 2)) + [np.nan] * (most - len(best))
            ey = list(best["Year"]) + [np.nan] * (most - len(best))
            if (int(r["Seasons"]) != len(best)
                    or not all((pd.isna(a) and pd.isna(b)) or a == b for a, b in zip(y, ey))
                    or not all((pd.isna(a) and pd.isna(b)) or abs(a - b) < 1e-9 for a, b in zip(v, ev))):
                bad.append(pl)
        check(P, f"Peaks {kind}: each row lists his seasons that count, best first", not bad, bad)
        for span in spans:
            n = int(span.split("-")[1])
            exp = {}
            for pl, g in seas.items():
                if span.startswith("top"):
                    if len(g) >= n:
                        exp[pl] = val(g.nlargest(n, "Total rPC/g"))
                else:
                    ws = [g.iloc[i:i + n] for i in range(len(g) - n + 1)]
                    ws = [w for w in ws if w["yr"].iloc[-1] - w["yr"].iloc[0] <= n
                          and (kind == "RS" or all(games.get((pl, yy), 0) <= 2 for yy in
                                                   range(w["yr"].iloc[0], w["yr"].iloc[-1]) if yy not in set(w["yr"])))]
                    if ws:
                        exp[pl] = max(val(w) for w in ws)
            has = got[span].dropna()
            diff = sorted(set(has.index) ^ set(exp))
            err = (has - pd.Series(exp).reindex(has.index)).abs()
            off = err[err > 0.005 + 1e-9]
            lines = [f"{p}: has a value but no such span, or the reverse" for p in diff]
            lines += [f"{p}: {has[p]:.2f}, his best {exp[p]:.4f}" for p in off.index]
            if span.startswith("stretch"):
                # its first and last season: N of his seasons that count, giving the span's value
                for pl in has.index:
                    if pl not in seas:
                        continue
                    g = seas[pl]
                    w = g[(g["Year"] >= got.at[pl, f"{span} from"]) & (g["Year"] <= got.at[pl, f"{span} to"])]
                    if (len(w) != n or w["Year"].iloc[0] != got.at[pl, f"{span} from"]
                            or w["Year"].iloc[-1] != got.at[pl, f"{span} to"] or abs(val(w) - exp.get(pl, np.nan)) > 1e-9):
                        lines.append(f"{pl}: from/to {got.at[pl, f'{span} from']}-{got.at[pl, f'{span} to']} isn't his best stretch")
                blank = got.loc[~got.index.isin(has.index), [f"{span} from", f"{span} to"]].notna().any(axis=1)
                lines += [f"{p}: from/to filled with no value" for p in blank[blank].index]
            check(P, f"Peaks {kind} {span}: his best span (to the 2 digits shown), with its first and last season",
                  not lines, lines)
