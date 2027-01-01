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
# The shooting columns' colours (scripts/site/league_shooting.py): each context and play type, and the context
# whose plays its attempts are measured against
SHOT_CONTEXT = {"Total": "Scoring", "On-ball": "On-ball", "Off-ball: Space": "Off-ball: Space",
                "Off-ball: Crash": "Off-ball: Crash", "Transition": "Transition"}
SHOT_CONTEXT.update({t: "On-ball" for t in ("ISO", "PnR ball handler", "Post-up", "Misc")})
SHOT_CONTEXT.update({t: "Off-ball: Space" for t in ("Spot-up", "Off-screen", "Handoff", "Pop")})
SHOT_CONTEXT.update({t: "Off-ball: Crash" for t in ("Cut", "Putbacks", "Roll")})
# (name, FGA column, FG% column): overall and from each distance (eFG% for two-point distances)
SHOT_PAIRS = [(n, f"{n}{d} FGA", f"{n}{d} " + ("FG%" if d in ("", " 3PT") else "eFG%")) for n in SHOT_CONTEXT
              for d in ("", " 0-3 ft", " 3-10 ft", " 10-16 ft", " 16 ft-3PT", " 3PT")]
# The stats tables' overall shooting: each context's TS%, out of FGA + 0.44 x FTA
SHOT_TS = ["Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Transition"]
# The other percentages with a colour, and the column each player's is weighted by (Plays/g: times his games)
SHOT_OTHER = {"Total FT%": "Total FTA", "On-ball playmaking ratio": "On-ball Plays/g",
              "Transition playmaking ratio": "Transition Plays/g"}
SHOT_OTHER.update({f"{n} {d} catch-and-shoot %": f"{n} {d} FGA" for n in SHOT_TS for d in ("16 ft-3PT", "3PT")})


def shooting_averages(df):
    """One season type's rows (full precision, every player) -> {season: {FGA or FTA column: the league's attempts
    per play in its context, percentage column: the league's (each player's weighted by his attempts)}}."""
    out = {}
    for season, g in df.groupby(df["Year"].str.strip()):
        avg, games = {}, g["Games"].astype(float)
        for name, fga, pct in SHOT_PAIRS:
            if fga not in g or pct not in g:
                continue
            a, v = g[fga].astype(float), g[pct].astype(float)
            if not a.sum() > 0:
                continue
            plays = (g[f"{SHOT_CONTEXT[name]} Plays/g"].astype(float) * games).sum()
            if plays > 0:
                avg[fga] = a.sum() / plays
            has = v.notna() & (a > 0)
            if a[has].sum() > 0:
                avg[pct] = (v[has] * a[has]).sum() / a[has].sum()
        for n in SHOT_TS:
            v, w = g[f"{n} TS%"].astype(float), g[f"{n} FGA"].astype(float) + 0.44 * g[f"{n} FTA"].astype(float)
            has = v.notna() & (w > 0)
            if w[has].sum() > 0:
                avg[f"{n} TS%"] = (v[has] * w[has]).sum() / w[has].sum()
        for name, ctx in SHOT_CONTEXT.items():
            fta, plays = g[f"{name} FTA"].astype(float).sum(), (g[f"{ctx} Plays/g"].astype(float) * games).sum()
            if fta > 0 and plays > 0:
                avg[f"{name} FTA"] = fta / plays
        for pct, by in SHOT_OTHER.items():
            v, w = g[pct].astype(float), g[by].astype(float) * (games if by.endswith("/g") else 1)
            has = v.notna() & (w > 0)
            if w[has].sum() > 0:
                avg[pct] = (v[has] * w[has]).sum() / w[has].sum()
        out[season] = avg
    return out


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
    guarded("Most similar seasons", similar_seasons)
    guarded("All-time peaks", peaks)
    from . import title_checks
    guarded("Title baseline", title_checks.published, seasons)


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
    # The site's files carry the title baseline's Ceiling factor too (build_site_data.py)
    title_csv = os.path.join(DATA, "league-table-combined-title.csv")
    if os.path.exists(title_csv):
        full_all = full_all.merge(_read(title_csv, exact=True)[KEYS + ["Ceiling factor"]], on=KEYS, how="left")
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
        # The All seasons page's shooting columns: the shot chart's, for the same rows in the same order
        shots_file = os.path.join(SITE, f"league-table-shots{sfx}.csv")
        if check(P, f"site/league-table-shots{sfx}.csv exists", os.path.exists(shots_file)) and fullc is not None:
            same_values(bsc, fullc[KEYS + bsd.SHOOTING_COLUMNS], _read(shots_file), f"site/league-table-shots{sfx}.csv")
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
        # Player files (the Player page's Career tab): one per file name for the index's players, nothing
        # else, and together the same rows as the full file's player-seasons with the snapshot minimum, with
        # the shot chart's shooting columns (build_site_data.SHOOTING_COLUMNS) after the master's
        folder = os.path.join(SITE, "players")
        want = {bsd.player_file(n) + sfx + ".csv" for n in exp}
        have = {f for f in (os.listdir(folder) if os.path.isdir(folder) else [])
                if (f.endswith(sfx + ".csv") if sfx else (f.endswith(".csv") and not f.endswith(("-playoffs.csv", "-title.csv"))))}
        if check(P, f"site/players/: a file for each player in index{sfx}.json, and no others", want == have,
                 [f"missing {f}" for f in sorted(want - have)][:10] + [f"extra {f}" for f in sorted(have - want)][:10]):
            order = lambda df: df.sort_values(KEYS, kind="mergesort").reset_index(drop=True)
            if fullc is not None:
                snap = pd.concat([snap, fullc.loc[snap.index, bsd.SHOOTING_COLUMNS]], axis=1)
            same_values(bsc, order(snap), order(pd.concat([_read(os.path.join(folder, f)) for f in sorted(have)],
                                                          ignore_index=True)), f"site/players/*{sfx}.csv, all players")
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
        # ...and each shot chart FGA and FTA column per game, per 36 minutes and per 75 possessions, as the Player
        # Snapshot works them out from the numbers it shows (1 digit)
        shown = lambda c: bsc.round_like_page(both[c].astype(float), bsc.digits(c))  # noqa: E731
        for u, base, n in (("g", "Games", 1), ("36", "Minutes", 36), ("75", "Possessions", 75)):
            d = shown(base).where(shown(base) > 0) / n
            for c in fullc.columns:
                if not c.endswith((" FGA", " FTA")):
                    continue
                v = np.sort(bsc.round_like_page(shown(c) / d, 1)[poss].dropna().to_numpy())
                if len(v):
                    lo = v[int(np.floor(cr["trim"] * (len(v) - 1) + 0.5))]
                    hi = v[int(np.floor((1 - cr["trim"]) * (len(v) - 1) + 0.5))]
                    if lo < hi:
                        exp[f"{c}/{u}"] = [float(lo), float(hi)]
        # ...and each FGA and FG% column's gap from average, as the page works it out from the numbers it shows:
        # attempts per 75 possessions minus (context Plays/75 - rPlays/75) x the league's attempts per play;
        # FG% minus the league's; FTA as FGA, and the other percentages as FG%. The averages: league-shooting.json, which must be the league's
        lf = os.path.join(SITE, f"league-shooting{sfx}.json")
        if check(P, f"site/league-shooting{sfx}.json exists", os.path.exists(lf)):
            with open(lf, encoding="utf-8") as fh:
                avg = json.load(fh)["seasons"]
            want = shooting_averages(both)
            off = [f"{y} {c}: {avg.get(y, {}).get(c)} vs {v:.6f}" for y, cols in want.items() for c, v in cols.items()
                   if c not in avg.get(y, {}) or abs(avg[y][c] - v) > 1e-6]
            off += [f"{y} {c}: not the league's" for y, cols in avg.items() for c in cols if c not in want.get(y, {})]
            check(P, f"league-shooting{sfx}.json: the league's attempts per play and percentage in each column, "
                     f"each season", not off, off[:10])
            year = both["Year"].str.strip()

            def from_expected(att, name):
                ctx = SHOT_CONTEXT[name]
                return (shown(att) / shown("Possessions").where(shown("Possessions") > 0) * 75
                        - (shown(f"{ctx} Plays/75") - shown(f"{ctx} rPlays/75"))
                        * year.map(lambda y: avg.get(y, {}).get(att)).astype(float))

            def from_league(pct):
                return shown(pct) - year.map(lambda y: avg.get(y, {}).get(pct)).astype(float)
            sets = [[(pct + " vs league", from_league(pct)) for pct in SHOT_OTHER]]
            sets += [[(f"{name} FTA vs expected", from_expected(f"{name} FTA", name))] for name in SHOT_CONTEXT]
            for name, fga, pct in SHOT_PAIRS:
                if fga not in both or pct not in both:
                    continue
                gs = [(fga + " vs expected", from_expected(fga, name)), (pct + " vs league", from_league(pct))]
                if name in SHOT_TS and fga == f"{name} FGA":
                    gs.append((f"{name} TS% vs league", from_league(f"{name} TS%")))
                sets.append(gs)
            for gs in sets:
                for c, g in gs:
                    v = np.sort(g[poss].dropna().to_numpy())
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


# ── most similar seasons ───────────────────────────────────────────────────────────────────────────────

SIMILAR_ROWS = ["Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect", "Transition",
                "Scoring", "Playmaking"]


def similar_seasons():
    """site/{season}-similar.json against distances worked out here one player-season at a time. The 16 stats
    are creation usage and rPC/g in each of the overview card's rows, scaled 0-1 over regular seasons with
    1,000+ possessions. Every player-season the Snapshot shows has the 10 closest other players of its season
    type (1,000+ possessions; playoffs 300+), each at his closest season, plus his other seasons at least as
    close as the 10th player's. Score: 1 minus the distance, as a whole percentage, never below 0%."""
    cols = [f"{r} creation usage" for r in SIMILAR_ROWS] + [f"{r} rPC/g" for r in SIMILAR_ROWS]
    tables = {}
    for kind, sfx, *_ in SITE_TYPES:
        t = _read(os.path.join(DATA, f"league-table-site{sfx}.csv"), exact=True)
        t["Year"] = t["Year"].str.strip()
        tables[kind] = t
    rs = tables["RS"]
    x = rs.loc[rs["Possessions"] >= 1000, cols].dropna().to_numpy(float)
    lo, hi = x.min(axis=0), x.max(axis=0)
    eps = 1e-6
    for kind, sfx, snap_min, pool_min in SITE_TYPES:
        t = tables[kind]
        files = {y: os.path.join(SITE, f"{y}{sfx}-similar.json") for y in sorted(t["Year"].unique())}
        missing = [y for y, f in files.items() if not os.path.exists(f)]
        if not check(P, f"A similar seasons file for every season ({kind})", not missing, missing):
            continue
        got = {}
        for y, f in files.items():
            with open(f, encoding="utf-8") as fh:
                got.update({(n, y): v for n, v in json.load(fh).items()})
        t = t[t[cols].notna().all(axis=1)]
        shown = t[t["Possessions"] >= snap_min].drop_duplicates(["Player", "Year"])
        keys = list(zip(shown["Player"], shown["Year"]))
        diff = sorted(set(keys) ^ set(got))
        check(P, f"Similar seasons ({kind}): a list for every player-season with {snap_min}+ possessions", not diff,
              [f"{n} {y}" for n, y in diff])
        pool = t[t["Possessions"] >= pool_min]
        pn, scaled = pool["Player"].to_numpy(str), (pool[cols].to_numpy(float) - lo) / (hi - lo)
        at = {k: i for i, k in enumerate(zip(pool["Player"], pool["Year"]))}
        bad = []
        for key, v in zip(keys, (shown[cols].to_numpy(float) - lo) / (hi - lo)):
            if key not in got:
                continue
            lst, who = got[key], f"{key[0]} {key[1]}"
            rows = [[at.get((n, y), -1) for y, _ in seasons] for n, seasons in lst]
            flat = [i for r in rows for i in r]
            names = [n for n, _ in lst]
            if len(set(names)) != 10 or len(names) != 10 or key[0] in names or -1 in flat or len(set(flat)) != len(flat):
                bad.append(f"{who}: not 10 other players' seasons with {pool_min}+ possessions")
                continue
            dist = np.sqrt(((scaled - v) ** 2).sum(axis=1))
            d = [dist[r] for r in rows]
            last = d[-1][0]
            listed = np.zeros(len(dist), bool)
            listed[flat] = True
            if (dist[flat] > last + eps).any() or ((dist < last - eps) & ~listed & (pn != key[0])).any():
                bad.append(f"{who}: a closer season is missing, or one is past the 10th player's")
            elif any((np.diff(r) < -eps).any() for r in d) or (np.diff([r[0] for r in d]) < -eps).any():
                bad.append(f"{who}: not closest first")
            elif (np.abs(100 * np.maximum(0, 1 - dist[flat]) - [s for _, ss in lst for _, s in ss]) > 0.5 + eps).any():
                bad.append(f"{who}: a score isn't 1 minus the distance")
        check(P, f"Similar seasons ({kind}): the closest seasons, closest first, with their scores "
                 f"({len(keys):,} lists)", not bad, bad)


# ── all-time peaks ─────────────────────────────────────────────────────────────────────────────────────

def peaks():
    """For each season type and span, one row per player with such a span, made of his seasons that count
    (the League table's minimum of possessions). Top N: his N best seasons by Total rPC/g, best first.
    Stretch N: N such seasons in a row, one year allowed in between (playoffs: only a year he played 2
    playoff games or fewer), in order. The stats are worked out here from his totals over the span: rPC
    over games, plays over possessions, rPC over plays; rTS and rTOV and rPE back to points and turnovers
    by his shots, plays and passes."""
    bsc = _load("build_site_csv", "scripts/site/build_site_csv.py")
    path = os.path.join(DATA, "all-time-peaks.csv")
    if not check(P, "all-time-peaks.csv exists", os.path.exists(path), path):
        return
    contexts = [f"{c} rPC/g" for c in ("On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
                                       "Transition")]
    est = "Estimated play-type share"
    pk = pd.read_csv(path, keep_default_na=False, na_values=[""],
                     dtype={"Player": str, "Seasons": str, "Estimated shares": str}, low_memory=False)
    ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=["Player", "Year", "Season type", "Games", "Possessions", est, "Total rPC/g",
                              "Total rPlays/g", "Total rTS", "Total rPE", "Total rTOV", "Total Plays/g",
                              "Scoring Plays/g", "Scoring Turnovers/g", "Playmaking Plays/g",
                              "Playmaking Turnovers/g", *contexts],
                     float_precision="round_trip")
    ms["Year"] = ms["Year"].str.strip()
    ms[est] = bsc.round_like_page(ms[est].astype(float), 1).fillna(0)
    spans = ["top-1", "top-3", "top-5", "top-7", "stretch-3", "stretch-5", "stretch-7"]
    extra = sorted(set(pk["Span"]) ^ set(spans)) + sorted(set(pk["Season type"]) - {"RS", "Playoffs"})
    check(P, "Peaks: the spans the page offers, in both season types", not extra, extra)

    def totals(g):
        """His season totals: what each stat adds up."""
        t = pd.DataFrame({"Player": g["Player"], "Year": g["Year"], "yr": g["yr"], "value": g["Total rPC/g"],
                          "est": g[est], "games": g["Games"], "poss": g["Possessions"]})
        for c in ["Total rPC/g", "Total rPlays/g", "Total Plays/g", *contexts]:
            t[c] = g[c] * g["Games"]
        t["shots"] = (g["Scoring Plays/g"] - g["Scoring Turnovers/g"]) * g["Games"]
        t["passes"] = ((g["Playmaking Plays/g"] - g["Playmaking Turnovers/g"]) * g["Games"]).where(g["Total rPE"].notna(), 0)
        t["ts"] = g["Total rTS"] * t["shots"]
        t["pe"] = (g["Total rPE"] * t["passes"]).fillna(0)
        t["tov"] = g["Total rTOV"] * t["Total Plays/g"]
        return t

    for kind, minimum in (("RS", 1000), ("Playoffs", 300)):
        allk = ms[ms["Season type"] == kind]
        games = {(pl, int(y[:4]) + 1): g for pl, y, g in zip(allk["Player"], allk["Year"], allk["Games"])}
        q = allk[allk["Total rPC/g"].notna() & (bsc.round_like_page(allk["Possessions"], 0) >= minimum)].copy()
        q["yr"] = q["Year"].str[:4].astype(int) + 1
        seas = {pl: g.sort_values("yr") for pl, g in totals(q).groupby("Player")}

        def per_game(w):
            return w["Total rPC/g"].to_numpy().sum() / w["games"].to_numpy().sum()

        for span in spans:
            n = int(span.split("-")[1])
            exp = {}
            for pl, g in seas.items():
                if span.startswith("top"):
                    if len(g) >= n:
                        exp[pl] = g.sort_values("value", ascending=False, kind="mergesort").head(n)
                else:
                    ws = [g.iloc[i:i + n] for i in range(len(g) - n + 1)]
                    ws = [w for w in ws if w["yr"].iloc[-1] - w["yr"].iloc[0] <= n
                          and (kind == "RS" or all(games.get((pl, yy), 0) <= 2 for yy in
                                                   range(w["yr"].iloc[0], w["yr"].iloc[-1]) if yy not in set(w["yr"])))]
                    if ws:
                        exp[pl] = max(ws, key=per_game)
            got = pk[(pk["Season type"] == kind) & (pk["Span"] == span)].set_index("Player")
            diff = sorted(set(got.index) ^ set(exp))
            check(P, f"Peaks {kind} {span}: one row per player with such a span", got.index.is_unique and not diff,
                  [f"player {p}" for p in diff] + ([] if got.index.is_unique else ["players listed twice"]))
            if not got.index.is_unique or not len(got):
                continue
            both = [pl for pl in got.index if pl in exp]
            if not both:
                continue
            got = got.loc[both]
            bad = [pl for pl in both if got.at[pl, "Seasons"].split(" ") != list(exp[pl]["Year"])
                   or [float(v) for v in got.at[pl, "Estimated shares"].split(" ")] != list(exp[pl]["est"])]
            check(P, f"Peaks {kind} {span}: his best span's seasons, with their estimated shares", not bad, bad)
            t = pd.concat([exp[pl] for pl in both]).drop(columns=["Year", "yr", "value", "est"]).groupby("Player").sum()
            t = t.loc[both]
            want = {"Total creation usage": (100 * t["Total Plays/g"] / t["poss"], 1),
                    "Total rORTG": (100 * t["Total rPC/g"] / t["Total Plays/g"], 1),
                    "Total rPlays/g": (t["Total rPlays/g"] / t["games"], 1),
                    "Total rTS": (t["ts"] / t["shots"], 1),
                    "Total rPE": (t["pe"] / t["passes"].where(t["passes"] > 0), 1),
                    "Total rTOV": (t["tov"] / t["Total Plays/g"], 1),
                    **{c: (t[c] / t["games"], 2) for c in ["Total rPC/g", *contexts]}}
            lines = []
            for c, (v, d) in want.items():
                off = ((got[c] - v).abs() > 0.5 * 10 ** -d + 1e-9) | (got[c].isna() != v.isna())
                lines += [f"{pl}: {c} {got.at[pl, c]}, from his totals {v[pl]:.4f}" for pl in off[off].index]
            check(P, f"Peaks {kind} {span}: every stat is his total over the span (to the digits shown)", not lines, lines)
    peak_views(pk, bsc)
    peak_shooting(pk, bsc)
    peak_gaps(pk, bsc)


def peak_views(pk, bsc):
    """The page's other views, for the best season and the stretches: each stat over the span's seasons
    (the seasons checked above), as his totals within its context. Value and rPlays per game over games,
    creation usage over possessions; rORTG, rTOV and playmaking % over the context's plays; rTS over its
    shots (Space and Crash: plays less turnovers; On-ball and Transition: less playmaking plays); rPE over
    its passes (Connect: plays less turnovers; On-ball and Transition: playmaking plays). The other spans
    leave them blank."""
    ctxs = ["On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect", "Transition", "Scoring", "Playmaking"]
    want = {}
    for c in ctxs:
        want.update({f"{c} rPC/g": "games", f"{c} creation usage": "poss", f"{c} rORTG": f"{c} plays",
                     f"{c} rPlays/g": "games", f"{c} rTOV": f"{c} plays", f"{c} Plays/g": "games"})
    for c in ("On-ball", "Off-ball: Space", "Off-ball: Crash", "Transition"):
        want[f"{c} rTS"] = f"{c} shots"
    for c in ("On-ball", "Off-ball: Connect", "Transition"):
        want[f"{c} rPE"] = f"{c} passes"
    for c in ("On-ball", "Transition"):
        want.update({f"{c} Scoring rPC/g": "games", f"{c} Playmaking rPC/g": "games",
                     f"{c} playmaking ratio": f"{c} plays"})
    want["Total Plays/g"] = "games"
    want = {k: v for k, v in want.items() if k not in ("On-ball rPC/g", "Off-ball: Space rPC/g", "Off-ball: Crash rPC/g",
                                                       "Off-ball: Connect rPC/g", "Transition rPC/g")}
    missing = [c for c in want if c not in pk.columns]
    if not check(P, "Peaks: a column for each stat of the other views", not missing, missing):
        return
    inputs = [f"{c} Plays/g" for c in ctxs] + [f"{c} Turnovers/g" for c in ("Off-ball: Space", "Off-ball: Crash",
                                                                           "Off-ball: Connect")] + [
        "On-ball Playmaking Plays/g", "Transition Playmaking Plays/g"]
    ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=list(dict.fromkeys(["Player", "Year", "Season type", "Games", "Possessions", *want, *inputs])),
                     float_precision="round_trip")
    ms["Year"] = ms["Year"].str.strip()
    # The seasons that count (two players with one name can share a season: only one counts)
    minimum = ms["Season type"].map({"RS": 1000, "Playoffs": 300})
    ms = ms[bsc.round_like_page(ms["Possessions"], 0) >= minimum].reset_index(drop=True)
    g, z = ms["Games"], lambda c: ms[c].fillna(0)  # noqa: E731
    w = {"games": g, "poss": ms["Possessions"]}
    for c in ctxs:
        w[f"{c} plays"] = z(f"{c} Plays/g") * g
    for c in ("Off-ball: Space", "Off-ball: Crash"):
        w[f"{c} shots"] = (z(f"{c} Plays/g") - z(f"{c} Turnovers/g")) * g
    w["Off-ball: Connect passes"] = (z("Off-ball: Connect Plays/g") - z("Off-ball: Connect Turnovers/g")) * g
    for c in ("On-ball", "Transition"):
        w[f"{c} shots"] = (z(f"{c} Plays/g") - z(f"{c} Playmaking Plays/g")) * g
        w[f"{c} passes"] = z(f"{c} Playmaking Plays/g") * g
    sums = ms[["Player", "Year", "Season type"]].copy()
    for c, by in want.items():
        has = ms[c].notna()
        sums[c + "|vw"] = (ms[c] * w[by]).where(has, 0)
        sums[c + "|w"] = w[by].where(has, 0)
    views = ("top-1", "stretch-3", "stretch-5", "stretch-7")
    on = pk["Span"].isin(views)
    blank = [c for c in want if pk.loc[~on, c].notna().any()]
    check(P, "Peaks: the other views' stats blank for the N best seasons", not blank, blank)
    rows = pk.loc[on, ["Season type", "Span", "Player", "Seasons"]].assign(Year=lambda d: d["Seasons"].str.split(" "))
    rows = rows.explode("Year").merge(sums, on=["Player", "Year", "Season type"], how="left")
    tot = rows.groupby(["Season type", "Span", "Player"], sort=False).sum(numeric_only=True)
    got = pk.loc[on].set_index(["Season type", "Span", "Player"]).loc[tot.index]
    lines = []
    for c in want:
        v = tot[c + "|vw"] / tot[c + "|w"].where(tot[c + "|w"] > 0)
        d = bsc.digits(c)
        off = ((got[c] - v).abs() > 0.5 * 10 ** -d + 1e-9) | (got[c].isna() != v.isna())
        lines += [f"{k[0]} {k[1]} {k[2]}: {c} {got.at[k, c]}, from his totals {v[k]:.4f}" for k in off[off].index][:5]
    check(P, f"Peaks: the other views' stats are his totals over the span, within each context "
             f"({len(tot):,} rows, {len(want)} stats)", not lines, lines)


def peak_shooting(pk, bsc):
    """The shooting columns for the best season and the stretches: FGA, FTA and games are his totals over the
    span; FG% (eFG% for a two-point distance), FT% and catch-and-shoot % his makes (or catch-and-shoot shots)
    over the attempts they're out of, from the seasons that show them. Distances and 3P% by context and
    catch-and-shoot % come from the span's seasons from 2013-14 on, their FGA his FGA per game in those seasons
    times the span's games (blank with no such season). The other spans leave them blank."""
    ctxs = ["Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Transition"]
    dists = ["0-3 ft", "3-10 ft", "10-16 ft", "16 ft-3PT", "3PT"]
    sums = ["Games"] + [f"{c} {k}" for c in ctxs for k in ["FGA", "FTA"] + [f"{d} FGA" for d in dists]]
    pcts = {"Total FT%": "Total FTA"}
    for c in ctxs:
        pcts[f"{c} TS%"] = f"{c} TSA"        # true shooting attempts, FGA + 0.44 x FTA
        for d in dists:
            pcts[f"{c} {d} " + ("FG%" if d == "3PT" else "eFG%")] = f"{c} {d} FGA"
        pcts[f"{c} 16 ft-3PT catch-and-shoot %"] = f"{c} 16 ft-3PT FGA"
        pcts[f"{c} 3PT catch-and-shoot %"] = f"{c} 3PT FGA"
    from2014 = {k for k in [*sums, *pcts] if "catch-and-shoot" in k
                or (not k.startswith("Total") and any(f" {d} " in k for d in dists))}
    missing = [c for c in [*sums, *pcts] if c not in pk.columns]
    if not check(P, "Peaks: a column for each shooting column", not missing, missing):
        return
    keys = ["Player", "Year", "Season type"]
    ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=keys + ["Possessions", "Games"] + [k for k in pcts if k.endswith(("eFG%", "TS%"))],
                     float_precision="round_trip")
    ch = pd.read_csv(CHART_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=keys + [k for k in dict.fromkeys([*sums, *pcts]) if k != "Games"
                                     and not k.endswith(("eFG%", "TS%"))], float_precision="round_trip")
    ms = pd.concat([ms, ch.drop(columns=keys)], axis=1)
    ms["Year"] = ms["Year"].str.strip()
    for c in ctxs:
        ms[f"{c} TSA"] = ms[f"{c} FGA"] + 0.44 * ms[f"{c} FTA"]
    ms = ms[bsc.round_like_page(ms["Possessions"], 0) >= ms["Season type"].map({"RS": 1000, "Playoffs": 300})]
    part = ms[keys].copy()
    later = ms["Year"] >= "2013-14"
    part["later games"] = ms["Games"].where(later, 0)
    for k in sums:
        use = later if k in from2014 else pd.Series(True, index=ms.index)
        part[k + "|v"] = ms[k].where(use, 0).fillna(0)
        part[k + "|n"] = (ms[k].isna() & use).astype(int)
    for k, by in pcts.items():
        has = ms[k].notna() & ms[by].notna() & (later if k in from2014 else True)
        part[k + "|vw"], part[k + "|w"] = (ms[k] * ms[by]).where(has, 0), ms[by].where(has, 0)
    views = ("top-1", "stretch-3", "stretch-5", "stretch-7")
    on = pk["Span"].isin(views)
    blank = [c for c in [*sums, *pcts] if pk.loc[~on, c].notna().any()]
    check(P, "Peaks: the shooting columns blank for the N best seasons", not blank, blank)
    rows = pk.loc[on, ["Season type", "Span", "Player", "Seasons"]].assign(Year=lambda d: d["Seasons"].str.split(" "))
    rows = rows.explode("Year").merge(part, on=keys, how="left")
    tot = rows.groupby(["Season type", "Span", "Player"], sort=False).sum(numeric_only=True)
    got = pk.loc[on].set_index(["Season type", "Span", "Player"]).loc[tot.index]
    lines = []
    for k in [*sums, *pcts]:
        if k in sums:
            v = tot[k + "|v"].where(tot[k + "|n"] == 0)
            if k in from2014:
                v = v * tot["Games|v"] / tot["later games"].where(tot["later games"] > 0)
        else:
            v = tot[k + "|vw"] / tot[k + "|w"].where(tot[k + "|w"] > 0)
        d = bsc.digits(k)
        off = ((got[k] - v).abs() > 0.5 * 10 ** -d + 1e-9) | (got[k].isna() != v.isna())
        lines += [f"{i[0]} {i[1]} {i[2]}: {k} {got.at[i, k]}, from his seasons {v[i]:.4f}" for i in off[off].index][:5]
    check(P, f"Peaks: the shooting columns are his totals over the span ({len(tot):,} rows, {len(sums) + len(pcts)} columns)",
          not lines, lines)


def peak_gaps(pk, bsc):
    """The shooting columns' gaps from average for the best season and the stretches, over the same seasons as
    the columns (from 2013-14 on for distances and 3P% by context): FGA, his attempts minus the attempts we
    expect (FTA too), per 75 of his possessions (each season's expected attempts his expected plays, plays - rPlays, x
    that season's league attempts per play in the context, league-shooting.json); FG%, his percentage minus
    the league's, each season weighted by his attempts (FT%, catch-and-shoot % and playmaking % too, the last by
    his plays in the context). Blank for the other spans."""
    pairs = [p for p in SHOT_PAIRS if p[0] in SHOT_TS]
    # Percentages: FG% from each distance (by its FGA) and TS% overall (by FGA + 0.44 x FTA)
    pcts = [(pct, fga) for n, fga, pct in pairs if pct != f"{n} FG%"] + [(f"{n} TS%", f"{n} TSA") for n in SHOT_TS]
    pcts += list(SHOT_OTHER.items())
    pairs += [(n, f"{n} FTA", None) for n in SHOT_TS]
    gaps = [fga + " vs expected" for _, fga, _ in pairs] + [pct + " vs league" for pct, _ in pcts]
    missing = [c for c in gaps if c not in pk.columns]
    if not check(P, "Peaks: a gap from average for each shooting and playmaking % column", not missing, missing):
        return
    keys = ["Player", "Year", "Season type"]
    ctxs = sorted({SHOT_CONTEXT[n] for n, *_ in pairs})
    in_master = ("eFG%", "TS%", "playmaking ratio")
    ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=keys + ["Possessions", "Games"] + [f"{c} {k}/g" for c in ctxs for k in ("Plays", "rPlays")]
                     + [pct for pct, _ in pcts if pct.endswith(in_master)], float_precision="round_trip")
    ch = pd.read_csv(CHART_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                     usecols=keys + list(dict.fromkeys([fga for _, fga, _ in pairs] + [f"{n} FTA" for n in SHOT_TS]
                                                       + [p for p, _ in pcts if not p.endswith(in_master)])),
                     float_precision="round_trip")
    ms = pd.concat([ms, ch.drop(columns=keys)], axis=1)
    for n in SHOT_TS:
        ms[f"{n} TSA"] = ms[f"{n} FGA"] + 0.44 * ms[f"{n} FTA"]
    pcts = [(p, by.replace("/g", "")) for p, by in pcts]
    for c in ctxs:
        ms[f"{c} Plays"] = ms[f"{c} Plays/g"] * ms["Games"]
    ms["Year"] = ms["Year"].str.strip()
    ms = ms[bsc.round_like_page(ms["Possessions"], 0) >= ms["Season type"].map({"RS": 1000, "Playoffs": 300})]
    avg = {}
    for kind, sfx in (("RS", ""), ("Playoffs", "-playoffs")):
        with open(os.path.join(SITE, f"league-shooting{sfx}.json"), encoding="utf-8") as fh:
            avg[kind] = json.load(fh)["seasons"]
    look = lambda c: pd.Series([avg[k].get(y, {}).get(c) for k, y in zip(ms["Season type"], ms["Year"])],  # noqa: E731
                               index=ms.index, dtype=float)
    later = ms["Year"] >= "2013-14"
    tracked = lambda c: "catch-and-shoot" in c or not c.startswith("Total") and any(f" {d} " in c for d in ("0-3 ft", "3-10 ft", "10-16 ft", "16 ft-3PT", "3PT"))  # noqa: E731,E501
    part = ms[keys].copy()
    for name, fga, _ in pairs:
        ctx = SHOT_CONTEXT[name]
        use = later if tracked(fga) else pd.Series(True, index=ms.index)
        expd = (ms[f"{ctx} Plays/g"] - ms[f"{ctx} rPlays/g"]) * ms["Games"] * look(fga)
        part[fga + "|d"] = (ms[fga] - expd).where(use, 0)
        part[fga + "|p"] = ms["Possessions"].where(use, 0)
        part[fga + "|n"] = ((ms[fga] - expd).isna() & use).astype(int)
    for pct, by in pcts:
        use = later if tracked(pct) else pd.Series(True, index=ms.index)
        has = ms[pct].notna() & ms[by].notna() & use
        part[pct + "|vw"] = ((ms[pct] - look(pct)) * ms[by]).where(has, 0)
        part[pct + "|w"] = ms[by].where(has, 0)
    views = ("top-1", "stretch-3", "stretch-5", "stretch-7")
    on = pk["Span"].isin(views)
    blank = [c for c in gaps if pk.loc[~on, c].notna().any()]
    check(P, "Peaks: the gaps from average blank for the N best seasons", not blank, blank)
    rows = pk.loc[on, ["Season type", "Span", "Player", "Seasons"]].assign(Year=lambda d: d["Seasons"].str.split(" "))
    rows = rows.explode("Year").merge(part, on=keys, how="left")
    tot = rows.groupby(["Season type", "Span", "Player"], sort=False).sum(numeric_only=True)
    got = pk.loc[on].set_index(["Season type", "Span", "Player"]).loc[tot.index]
    lines = []
    want = [(fga + " vs expected", (tot[fga + "|d"] / tot[fga + "|p"].where(tot[fga + "|p"] > 0) * 75)
             .where(tot[fga + "|n"] == 0)) for _, fga, _ in pairs]
    want += [(pct + " vs league", tot[pct + "|vw"] / tot[pct + "|w"].where(tot[pct + "|w"] > 0)) for pct, _ in pcts]
    for c, v in want:
        off = ((got[c] - v).abs() > 0.005 + 1e-9) | (got[c].isna() != v.isna())
        lines += [f"{i[0]} {i[1]} {i[2]}: {c} {got.at[i, c]}, from his seasons {v[i]:.4f}" for i in off[off].index][:5]
    check(P, f"Peaks: the gaps from average over the span ({len(tot):,} rows, {len(gaps)} columns)", not lines, lines)
