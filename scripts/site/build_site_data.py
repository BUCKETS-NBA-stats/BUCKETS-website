"""
scripts/site/build_site_data.py

Writes the data files the website's stat pages load, from the full-precision combined CSVs. Every number
is rounded to the digits the tables show (build_site_csv.py), so the pages only display what they read.

    python scripts/site/build_site_data.py

Writes, for each season type (SEASON_TYPES; the playoffs' files end in "-playoffs"):
    assets/data/league-table-site.csv     every season, one row per player-season (All-time leaders,
                                          which shows seasons from every year)
    assets/data/site/league-table-shots.csv  league-table-site.csv's rows (same order) with the shot chart
                                          file's SHOOTING_COLUMNS (All-time leaders' shooting columns,
                                          loaded the first time a view with them is picked)
    assets/data/site/players/{file}.csv   one player's seasons with the type's snapshot minimum of
                                          possessions (the Player page's Career tab), for each player in
                                          index.json: the season file's columns, then the shot chart
                                          file's SHOOTING_COLUMNS (the Career tab's shooting columns).
                                          {file} is player_file(name): "LeBron James" -> lebron-james
                                          (assets/js/stat-tables.js names it the same way).
                                          Files for players no longer in the index are removed
    assets/data/site/{season}.csv         one season of the same (League, Team, Player Snapshot)
    assets/data/site/{season}-shots.csv   one season of the shot chart file (Player Snapshot; League and Team
                                          for their shooting columns)
    assets/data/site/index.json           {"seasons": [...], "players": {player: [seasons]}}: the seasons,
                                          and each player's seasons with the type's snapshot minimum of
                                          possessions (the Player Snapshot's menus)
    assets/data/site/colour-ranges.json   {"min_poss": .., "trim": .., "ranges": {column: [lo, hi]}}: each
                                          column's colour scale, from player-seasons with the type's colour
                                          minimum of possessions across all seasons, from its TRIM to its
                                          1 - TRIM percentile (rounded values, as the page shows them).
                                          Columns where lo == hi have none. Also each FGA and FTA column per game,
                                          36 minutes and 75 possessions (fga_rates), and each shooting and
                                          playmaking % column's gap from average ("{column} vs expected", "{column} vs
                                          league": league_shooting.gaps, from the averages below), which
                                          aren't in the CSVs
    assets/data/site/league-shooting.json  {"seasons": {season: {column: average}}}: for each FGA and FTA
                                          column the league's attempts per play in its context, for each
                                          percentage (FG%, TS%, FT%, catch-and-shoot, playmaking) the league's, that season (league_shooting.averages, over
                                          every player, at full precision): the shooting columns are coloured
                                          by the gap from them
    assets/data/site/overview-scale.json  {"min_poss": .., "ranges": {column: [lo, hi, centre]}}: the
                                          Player Snapshot overview's scale for each OVERVIEW_COLUMNS column,
                                          over the regular season's colour-scale player-seasons (rounded
                                          values, as the page shows them): the lowest and highest value (the
                                          bar's two ends) and its centre (the line the bars start from: 0 for
                                          rPC, the median for creation usage). "volume_top": the highest
                                          creation usage among the overview's other rows (On-ball, Space,
                                          Crash, Connect, Transition, Scoring, Playmaking), the end of their
                                          volume bars (Overall's is Total creation usage's highest). Regular
                                          season only: the playoffs' overview uses it too
    assets/data/site/{season}-similar.json  {player: [[name, [[season, score], ...]], ...]}: the Player
                                          Snapshot's most similar seasons (see similar_lists)
e.g. assets/data/site/2024-25-playoffs.csv, assets/data/site/index-playoffs.json.

The title baseline (--title-master, the regular season only; scripts/calculate/title_baseline.py) has files of
its own, ending in "-title": league-table-site-title.csv, site/{season}-title.csv, site/players/{file}-title.csv
and site/colour-ranges-title.json (its own colour scales, shooting columns included). The page uses the regular
season's other files with them (shots, index, league shooting, overview scale, similar seasons). Its Ceiling
factor is added to the regular season's files too (it compares the two baselines).
"""

import argparse
import json
import math
import os
import re
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_site_csv import round_frame, round_like_page  # noqa: E402
import league_shooting  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
KEYS = ["Player", "Year", "Season type", "Tm"]
COLOUR_TRIM = 0.02          # a few extreme seasons don't wash out the rest
# Season type in the CSVs -> file suffix, colour minimum (the League table's default too) and snapshot
# minimum (the Player Career page's too). The playoffs' minimums come from docs/playoffs_plan.md: below
# 150 possessions a player's playoff numbers bear no relation to his regular season.
SEASON_TYPES = {
    "RS":       {"suffix": "",          "colour_min_poss": 1000, "snapshot_min_poss": 600},
    "Playoffs": {"suffix": "-playoffs", "colour_min_poss": 300,  "snapshot_min_poss": 150},
}
TITLE_SUFFIX = "-title"     # the title baseline's files (regular season)
SUFFIXES = ("-playoffs", TITLE_SUFFIX)


# The Player Snapshot's overview: each row's bar starts from its centre (0 for rPC, the median for creation
# usage) and runs to the right up to the highest regular season with the colour minimum of possessions, or to
# the left down to the lowest (the playoffs' overview uses the same scale)
OVERVIEW_COLUMNS = ["Total creation usage"] + [
    f"{c} rPC/{u}" for c in ("Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
                             "Transition", "Scoring", "Playmaking") for u in ("g", "36", "75")]

# The overview's volume bars below Overall: one scale for all of them, up to the highest of these
VOLUME_COLUMNS = [f"{c} creation usage" for c in ("On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
                                                    "Transition", "Scoring", "Playmaking")]

# The Player Snapshot's most similar seasons: the overview card's 16 stats, volume (creation usage) and value
# (rPC per game) in each of its 8 rows
SIMILAR_COLUMNS = ["Total creation usage"] + VOLUME_COLUMNS + [
    f"{c.removesuffix(' creation usage')} rPC/g" for c in ["Total creation usage"] + VOLUME_COLUMNS]
SIMILAR_COUNT = 10          # players in each list

# The shot chart columns the stat tables' shooting columns read (assets/js/stat-tables.js, shootingBlock)
# that the season file doesn't have, for each context with shots: added to the player files, and with every
# season's rows in league-table-shots.csv
SHOOTING_CONTEXTS = ("Total", "On-ball", "Off-ball: Space", "Off-ball: Crash", "Transition")
SHOOTING_COLUMNS = ["Total FT%"] + [
    f"{c} {stat}" for c in SHOOTING_CONTEXTS for stat in (
        "FGA", "FTA", "0-3 ft FGA", "3-10 ft FGA", "10-16 ft FGA", "16 ft-3PT FGA", "3PT FGA", "3PT FG%",
        "16 ft-3PT catch-and-shoot %", "3PT catch-and-shoot %")]


def read_full(path: str) -> pd.DataFrame:
    return pd.read_csv(path, keep_default_na=False, na_values=[""], low_memory=False,
                       dtype={k: str for k in KEYS}, float_precision="round_trip")


def colour_ranges(frames: list[pd.DataFrame], poss: pd.Series, min_poss: float) -> dict[str, list[float]]:
    """Each numeric column's colour scale over rows with min_poss+ possessions. Picks the values at
    round(q * (n - 1)) in the sorted list, halves rounded up like the page's Math.round."""
    ok = poss >= min_poss
    out = {}
    for df in frames:
        for col in df.columns:
            if col in KEYS or df[col].dtype.kind not in "fi" or col in ("Games", "Minutes", "Possessions"):
                continue
            vals = df.loc[ok, col].dropna().astype(float).sort_values().to_numpy()
            if not len(vals):
                continue
            at = lambda q: float(vals[math.floor(q * (len(vals) - 1) + 0.5)])
            lo, hi = at(COLOUR_TRIM), at(1 - COLOUR_TRIM)
            if lo < hi:
                out[col] = [lo, hi]
    return out


FGA_RATE_UNITS = {"g": ("Games", 1), "36": ("Minutes", 36), "75": ("Possessions", 75)}
FGA_RATE_DIGITS = 1


def fga_rates(m: pd.DataFrame, sh: pd.DataFrame) -> pd.DataFrame:
    """Every FGA and FTA column of the shot chart file per game, per 36 minutes and per 75 possessions ("{col}/g",
    "/36", "/75"), for their colour scales: the Player Snapshot's shot chart can show FGA and FTA that way. The page
    works them out from the numbers it reads (season total / Games, / Minutes x 36, / Possessions x 75, as
    scripts/calculate/build_season.py works out its /g, /36 and /75 columns) and shows 1 digit; so do these.
    m and sh: the same rows, rounded. Not written to the CSVs."""
    out = {}
    for u, (base, n) in FGA_RATE_UNITS.items():
        d = m[base].astype(float).where(m[base] > 0).to_numpy() / n
        for col in sh.columns:
            if col.endswith((" FGA", " FTA")):
                out[f"{col}/{u}"] = round_like_page(pd.Series(sh[col].astype(float).to_numpy() / d,
                                                              index=sh.index), FGA_RATE_DIGITS)
    return pd.DataFrame(out, index=sh.index)


def overview_scale(df: pd.DataFrame, min_poss: float) -> dict[str, list[float]]:
    """For each OVERVIEW_COLUMNS column over rows with min_poss+ possessions: [lowest, highest, centre (0 for
    rPC, the median for creation usage, picked as colour_ranges picks percentiles)]."""
    ok = df["Possessions"] >= min_poss
    out = {}
    for col in OVERVIEW_COLUMNS:
        vals = df.loc[ok, col].dropna().astype(float).sort_values().to_numpy()
        if not len(vals) or vals[0] >= vals[-1]:
            continue
        at = lambda q: float(vals[math.floor(q * (len(vals) - 1) + 0.5)])
        centre = at(0.5) if "rPC" not in col else 0.0
        out[col] = [float(vals[0]), float(vals[-1]), centre]
    return out


def volume_top(df: pd.DataFrame, min_poss: float) -> float:
    """The highest creation usage in any VOLUME_COLUMNS column over rows with min_poss+ possessions."""
    return float(df.loc[df["Possessions"] >= min_poss, VOLUME_COLUMNS].max().max())


def similar_scale(rs: pd.DataFrame, min_poss: float) -> tuple[np.ndarray, np.ndarray]:
    """Each SIMILAR_COLUMNS stat's lowest and highest value over regular seasons with min_poss+ possessions."""
    x = rs.loc[rs["Possessions"] >= min_poss, SIMILAR_COLUMNS].dropna().to_numpy(float)
    return x.min(axis=0), x.max(axis=0)


def similar_lists(df: pd.DataFrame, snapshot_min: float, pool_min: float, lo: np.ndarray, hi: np.ndarray) -> dict:
    """The most similar seasons to each player-season the Player Snapshot shows (snapshot_min+ possessions),
    among the same season type's player-seasons with pool_min+ possessions.

    We scale each stat so the lowest regular season is 0 and the highest is 1 (lo, hi: similar_scale). The
    distance between two seasons is the square root of the summed squared differences, and the similarity
    score is 1 minus the distance, as a whole percentage (0 where the distance is 1 or more).

    Returns {season: {player: [[name, [[season, score], ...]], ...]}}: the SIMILAR_COUNT closest other players,
    closest first. Each comes with his closest season, then his other seasons at least as close as the last
    player's, closest first."""
    has = df[SIMILAR_COLUMNS].notna().all(axis=1)
    # Two players with the same name in a season: the page shows the first, so we do too
    shown = df[has & (df["Possessions"] >= snapshot_min)].drop_duplicates(["Player", "Year"])
    pool = df[has & (df["Possessions"] >= pool_min)].sort_values("Player", kind="stable")
    q = (shown[SIMILAR_COLUMNS].to_numpy(float) - lo) / (hi - lo)
    p = (pool[SIMILAR_COLUMNS].to_numpy(float) - lo) / (hi - lo)
    names, starts, code = np.unique(pool["Player"].to_numpy(str), return_index=True, return_inverse=True)
    if len(names) <= SIMILAR_COUNT:
        return {}
    years = pool["Year"].str.strip().to_numpy(str)
    own = {n: i for i, n in enumerate(names)}
    q_code = np.array([own.get(n, -1) for n in shown["Player"]])
    q_names, q_years = shown["Player"].tolist(), shown["Year"].str.strip().tolist()
    p_sq = (p ** 2).sum(axis=1)
    out: dict = {}
    for a in range(0, len(q), 1000):
        b = q[a:a + 1000]
        # Squared distances to every season in the pool, rounded so equal ones tie whatever the machine
        d = np.round((b ** 2).sum(axis=1)[:, None] + p_sq[None] - 2 * b @ p.T, 9)
        d[q_code[a:a + 1000, None] == code[None]] = np.inf
        best = np.minimum.reduceat(d, starts, axis=1)          # each player's closest season
        last = np.partition(best, SIMILAR_COUNT - 1, axis=1)[:, SIMILAR_COUNT - 1]
        for i in range(len(b)):
            rows = np.flatnonzero(d[i] <= last[i])
            rows = rows[np.argsort(d[i][rows], kind="stable")]
            found: dict = {}
            for k in rows:
                name = str(names[code[k]])
                if name not in found and len(found) == SIMILAR_COUNT:
                    continue                                   # level with the last player
                score = max(0, math.floor(100 * (1 - math.sqrt(max(0.0, d[i][k]))) + 0.5))
                found.setdefault(name, []).append([str(years[k]), score])
            out.setdefault(q_years[a + i], {})[q_names[a + i]] = [[n, s] for n, s in found.items()]
    return out


def player_file(name: str) -> str:
    """A player's file name in site/players/, without the season type's suffix: lower case, each run of
    other characters a hyphen. stat-tables.js (playerFile) does the same."""
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "player"


def write_players(snap: pd.DataFrame, folder: str, sfx: str) -> int:
    """One CSV per player in folder (two names with the same file name share it; the page picks its
    player's rows by name). Removes the type's files for players no longer listed. Returns the file count."""
    os.makedirs(folder, exist_ok=True)
    names = {}
    for name in snap["Player"].unique():
        names.setdefault(player_file(name), []).append(name)
    for f, group in names.items():
        write_csv(snap[snap["Player"].isin(group)], os.path.join(folder, f + sfx + ".csv"))
    keep = {f + sfx + ".csv" for f in names}
    for old in os.listdir(folder):
        mine = old.endswith(sfx + ".csv") if sfx else (old.endswith(".csv") and
                                                       not any(old.endswith(x + ".csv") for x in SUFFIXES))
        if mine and old not in keep:
            os.remove(os.path.join(folder, old))
    return len(names)


def both_frames(m: pd.DataFrame, sh: pd.DataFrame) -> pd.DataFrame:
    """The master's rows with the shot chart's columns it doesn't have (same rows)."""
    return pd.concat([m, sh[[c for c in sh.columns if c not in m.columns]]], axis=1)


def write_csv(df: pd.DataFrame, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False, na_rep="")
    os.replace(tmp, path)


def write_json(obj, path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(tmp, path)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--master", default="assets/data/league-table-combined.csv")
    p.add_argument("--shot-chart", default="assets/data/shot-chart-combined.csv")
    p.add_argument("--title-master", default="assets/data/league-table-combined-title.csv")
    p.add_argument("--out-dir", default="assets/data")
    args = p.parse_args()
    path = lambda x: x if os.path.isabs(x) else os.path.join(REPO_ROOT, x)
    for f in (args.master, args.shot_chart, args.title_master):
        if not os.path.exists(path(f)):
            print(f"[ERROR] Missing input: {path(f)}")
            return 1
    out_dir = path(args.out_dir)

    try:
        master_full, shots_full = read_full(path(args.master)), read_full(path(args.shot_chart))
        title_full = read_full(path(args.title_master))
        # The Ceiling factor (title baseline's file) in the regular season's rows too
        cf = title_full[KEYS + ["Ceiling factor"]]
        if cf.duplicated(KEYS).any():
            print("[ERROR] Duplicate rows in the title baseline's file")
            return 1
        master_full = master_full.drop(columns=["Ceiling factor"], errors="ignore").merge(cf, on=KEYS, how="left")
        master, shots, title = round_frame(master_full), round_frame(shots_full), round_frame(title_full)
    except ValueError as e:
        print(f"[ERROR] {e}")
        return 1
    if len(master) != len(shots) or not (master[KEYS].to_numpy() == shots[KEYS].to_numpy()).all():
        print("[ERROR] The shot chart file's rows don't match the master's")
        return 1
    rs = (master["Season type"].str.strip() == "RS").to_numpy()
    if len(title) != rs.sum() or not (title[KEYS].to_numpy() == master.loc[rs, KEYS].to_numpy()).all():
        print("[ERROR] The title baseline file's rows don't match the master's regular-season rows")
        return 1
    missing = [c for c in SHOOTING_COLUMNS if c not in shots.columns]
    if missing:
        print(f"[ERROR] Shot chart columns missing for the shooting columns: {missing}")
        return 1

    kinds = master["Season type"].str.strip()
    unknown = sorted(set(kinds) - set(SEASON_TYPES))
    if unknown:
        print(f"[ERROR] Season types with no site files: {unknown}")
        return 1
    site_dir = os.path.join(out_dir, "site")
    size = lambda f: os.path.getsize(os.path.join(site_dir, f)) / 1e6
    lo, hi = similar_scale(master[(kinds == "RS").to_numpy()], SEASON_TYPES["RS"]["colour_min_poss"])
    for kind, st in SEASON_TYPES.items():
        sfx = st["suffix"]
        of_kind = (kinds == kind).to_numpy()
        m, sh = master[of_kind], shots[of_kind]
        if not len(m):
            continue
        write_csv(m, os.path.join(out_dir, f"league-table-site{sfx}.csv"))
        write_csv(sh[KEYS + SHOOTING_COLUMNS], os.path.join(site_dir, f"league-table-shots{sfx}.csv"))
        seasons = sorted(m["Year"].str.strip().unique())
        for season in seasons:
            rows = (m["Year"].str.strip() == season).to_numpy()
            write_csv(m[rows], os.path.join(site_dir, f"{season}{sfx}.csv"))
            write_csv(sh[rows], os.path.join(site_dir, f"{season}{sfx}-shots.csv"))

        snap = m[m["Possessions"] >= st["snapshot_min_poss"]]
        players = {name: sorted(g["Year"].str.strip().unique()) for name, g in snap.groupby("Player")}
        write_json({"seasons": seasons, "players": dict(sorted(players.items()))},
                   os.path.join(site_dir, f"index{sfx}.json"))
        n_files = write_players(pd.concat([snap, sh.loc[snap.index, SHOOTING_COLUMNS]], axis=1),
                                os.path.join(site_dir, "players"), sfx)

        # The shooting columns' averages (full precision, every player), and each row's gap from them as the
        # page works it out from the rounded numbers, for their colour scales
        full = both_frames(master_full[of_kind], shots_full[of_kind])
        avg = league_shooting.averages(full)
        write_json({"seasons": avg}, os.path.join(site_dir, f"league-shooting{sfx}.json"))
        gaps = league_shooting.gaps(both_frames(m, sh), avg)
        ranges = colour_ranges([m, sh, fga_rates(m, sh), gaps], m["Possessions"], st["colour_min_poss"])
        write_json({"min_poss": st["colour_min_poss"], "trim": COLOUR_TRIM, "ranges": ranges},
                   os.path.join(site_dir, f"colour-ranges{sfx}.json"))
        if not sfx:
            scale = overview_scale(m, st["colour_min_poss"])
            missing = [c for c in OVERVIEW_COLUMNS if c not in scale]
            if missing:
                print(f"[ERROR] No scale for the overview: {missing}")
                return 1
            write_json({"min_poss": st["colour_min_poss"], "ranges": scale,
                        "volume_top": volume_top(m, st["colour_min_poss"])},
                       os.path.join(site_dir, "overview-scale.json"))

        similar = similar_lists(m, st["snapshot_min_poss"], st["colour_min_poss"], lo, hi)
        for season in seasons:
            write_json(similar.get(season, {}), os.path.join(site_dir, f"{season}{sfx}-similar.json"))

        last = seasons[-1] + sfx
        print(f"[OK]   Written ({kind}): league-table-site{sfx}.csv "
              f"({os.path.getsize(os.path.join(out_dir, f'league-table-site{sfx}.csv')) / 1e6:.1f} MB), "
              f"{len(seasons)} season files (latest {size(last + '.csv'):.2f} MB + {size(last + '-shots.csv'):.2f} MB shots "
              f"+ {size(last + '-similar.json') * 1e3:.0f} KB similar seasons), "
              f"index{sfx}.json ({len(players)} players, {size(f'index{sfx}.json') * 1e3:.0f} KB), "
              f"{n_files} player files, "
              f"colour-ranges{sfx}.json ({len(ranges)} columns, {size(f'colour-ranges{sfx}.json') * 1e3:.0f} KB), "
              f"league-shooting{sfx}.json ({size(f'league-shooting{sfx}.json') * 1e3:.0f} KB)"
              + ("" if sfx else f", overview-scale.json ({size('overview-scale.json') * 1e3:.1f} KB)"))

    # The title baseline: the regular season's rows against it, with the regular season's shooting columns
    st, sfx = SEASON_TYPES["RS"], TITLE_SUFFIX
    sh = shots[rs].set_index(title.index)
    write_csv(title, os.path.join(out_dir, f"league-table-site{sfx}.csv"))
    seasons = sorted(title["Year"].str.strip().unique())
    for season in seasons:
        write_csv(title[(title["Year"].str.strip() == season).to_numpy()], os.path.join(site_dir, f"{season}{sfx}.csv"))
    snap = title[title["Possessions"] >= st["snapshot_min_poss"]]
    n_files = write_players(pd.concat([snap, sh.loc[snap.index, SHOOTING_COLUMNS]], axis=1),
                            os.path.join(site_dir, "players"), sfx)
    avg = league_shooting.averages(both_frames(master_full[rs], shots_full[rs]))
    gaps = league_shooting.gaps(both_frames(title, sh), avg)
    ranges = colour_ranges([title, sh, fga_rates(title, sh), gaps], title["Possessions"], st["colour_min_poss"])
    write_json({"min_poss": st["colour_min_poss"], "trim": COLOUR_TRIM, "ranges": ranges},
               os.path.join(site_dir, f"colour-ranges{sfx}.json"))
    print(f"[OK]   Written (title baseline): league-table-site{sfx}.csv "
          f"({os.path.getsize(os.path.join(out_dir, f'league-table-site{sfx}.csv')) / 1e6:.1f} MB), "
          f"{len(seasons)} season files, {n_files} player files, colour-ranges{sfx}.json ({len(ranges)} columns)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
