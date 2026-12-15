"""
Reads the old Synergy downloads (C:/BUCKETS/Basketball Data copy.zip, folder "SQL Secure Import")
into clean tables, one set per season, 2005-06 to 2023-24 (2023-24 runs only to late February or
early March 2024, when it was downloaded). Synergy stopped sharing some of these files on NBA.com
after that, so the archive can't be fetched again.

Writes to assets/data/raw/{season}/regular/:
  synergy_playtypes.parquet       one row per player, team and play type: the 11 NBA.com play types,
                                  the three "including passes" files (IsolationWithPasses,
                                  PRBallHandlerWithPasses, PostupWithPasses) and all half-court plays
                                  (HalfCourtOverall)
  synergy_assists.parquet         one row per player, team and split (All, HalfCourt, Transition):
                                  assists, twos and threes assisted, points per assist
  synergy_playtypes_team.parquet  team offence: Overall, HalfCourt, Transition
  nba_player_team_names.parquet   NBA.com's player game log summed by player and team (with names),
                                  used to match Synergy's names to NBA.com player IDs; fetched once
  nba_preseason_player_team.parquet  NBA.com's preseason shots and assists by player and team, for the
                                  preseason check; fetched once
  synergy_coverage.parquet        partial seasons only (2023-24, to March 20, 2024): each player's
                                  minutes with each team in the games the archive covers

Each Synergy row gets the NBA.com PLAYER_ID of the same player on the same team that season. Rows for
a player NBA.com doesn't list on that team in the regular season are dropped: a few plays a season,
about half of them from players who appeared only in that team's preseason. A check of every season
found no preseason games mixed into other players' totals (each player's Synergy shots fit his
regular-season shots with zero weight on his preseason shots).
reports/synergy_archive_report.json lists how every row was matched and every row dropped.

Synergy's games (GP) aren't reliable: they count games with a play logged, and two stints with the
same team can add to more than the team's games. Use NBA.com's games.

Usage:
  .venv/Scripts/python -I scripts/ingest/synergy_archive.py --zip "C:/BUCKETS/Basketball Data copy.zip"
  ... --seasons 2013-14 2014-15     (default: every season in the archive)
"""
import argparse
import difflib
import io
import json
import os
import re
import sys
import time
import unicodedata
import zipfile

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

RAW_ROOT = os.path.join(REPO_ROOT, "assets", "data", "raw")
ALIASES_PATH = os.path.join(REPO_ROOT, "mappings", "player_aliases.csv")
OVERRIDES_PATH = os.path.join(REPO_ROOT, "mappings", "synergy_overrides.csv")
REPORT_PATH = os.path.join(REPO_ROOT, "reports", "synergy_archive_report.json")

# File name part -> play type. Player files end " - Player Offensive.csv"; team files " - Team Offensive.csv".
PLAYER_PLAY_FILES = {
    "Isolation": "Isolation",
    "P&R Ball Handler": "PRBallHandler",
    "P&R Roll Man": "PRRollman",
    "Post-Up": "Postup",
    "Spot Up": "Spotup",
    "Hand Off": "Handoff",
    "Cut": "Cut",
    "Off Screen": "OffScreen",
    "Offensive Rebounds": "OffRebound",
    "Miscellaneous": "Misc",
    "Transition": "Transition",
    "Isolations Including Passes": "IsolationWithPasses",
    "Pick and Rolls Including Passes": "PRBallHandlerWithPasses",
    "Post-Ups Including Passes": "PostupWithPasses",
    "Overall Half Court": "HalfCourtOverall",
}
ASSIST_FILES = {
    "All Poss + Assists": "All",
    "Overall Offense - Half Court": "HalfCourt",
    "Transition": "Transition",  # the "Transition - Player Offensive(1).csv" file
}
TEAM_FILES = {
    "Overall": "Overall",
    "Overall Half Court": "HalfCourt",
    "Transition": "Transition",
}

PLAY_COLS = {
    "GP": "GP", "Poss": "POSS", "%Time": "PCT_TIME", "Pts": "PTS", "FG Att": "FGA", "FG Made": "FGM",
    "FG Miss": "FGMX", "2 FG Att": "FG2A", "2 FG Made": "FG2M", "3FG Att": "FG3A", "3 FG Made": "FG3M",
    "TO%": "TOV_PCT", "%FT": "FT_POSS_PCT", "%SF": "SF_POSS_PCT", "Score%": "SCORE_POSS_PCT",
    "FTA/FGA": "FTA_PER_FGA",
}
ASSIST_COLS = {
    "GP": "GP", "Poss": "POSS", "Ast": "AST", "%2 Ast": "AST2_PCT", "%3 Ast": "AST3_PCT", "PPA": "PTS_PER_AST",
    "Ast/TO": "AST_PER_TOV",
}


def make_key(s: str) -> str:
    """Same as _make_player_key() in scripts/stage/build_stage_season.py."""
    if not s:
        return ""
    s = unicodedata.normalize("NFKD", str(s))
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    for bad, good in [("Ł", "L"), ("ł", "l"), ("Đ", "D"), ("đ", "d"), ("Ø", "O"), ("ø", "o"), ("ß", "ss")]:
        s = s.replace(bad, good)
    return re.sub(r"[^a-z0-9]+", "", s.lower())


def season_from_folder(folder: str) -> str:
    a, b = folder.split("-")
    return f"20{a}-{b}"


def archive_seasons(z: zipfile.ZipFile) -> dict[str, str]:
    """{season: folder path inside the zip} for every season folder under SQL Secure Import."""
    out = {}
    for name in z.namelist():
        if name.startswith("__MACOSX"):
            continue
        m = re.search(r"^(.*SQL Secure Import/)(\d\d-\d\d)/", name)
        if m:
            out[season_from_folder(m.group(2))] = m.group(1) + m.group(2) + "/"
    return dict(sorted(out.items()))


def read_csv(z: zipfile.ZipFile, path: str) -> pd.DataFrame:
    text = z.read(path).decode("utf-8")
    lines = text.splitlines()
    if lines and lines[0].startswith("sep="):
        lines = lines[1:]
    return pd.read_csv(io.StringIO("\n".join(lines)))


def archive_playoff_seasons(z: zipfile.ZipFile) -> dict[str, str]:
    """{season: folder path inside the zip} for every playoffs folder under Synergy Playoff Scrapes."""
    out = {}
    for name in z.namelist():
        if name.startswith("__MACOSX"):
            continue
        m = re.search(r"^(.*Synergy Playoff Scrapes/(\d\d-\d\d) Synergy Playoffs/)", name)
        if m:
            out[season_from_folder(m.group(2))] = m.group(1)
    return dict(sorted(out.items()))


def find_file(z: zipfile.ZipFile, folder: str, part: str, level: str, suffix: str = "",
              kind: str = "Regular Season") -> str | None:
    """The one file in this season's folder named "... {kind} - {part} - {level} Offensive{suffix}.csv"."""
    want = f"{kind} - {part} - {level} Offensive{suffix}.csv"
    hits = [n for n in z.namelist() if n.startswith(folder) and n.endswith(want)]
    if len(hits) > 1:
        raise ValueError(f"more than one file for {want!r} in {folder}: {hits}")
    return hits[0] if hits else None


def team_ids() -> dict[str, int]:
    from nba_api.stats.static import teams
    return {t["full_name"]: t["id"] for t in teams.get_teams()}


# --- NBA.com roster for matching -------------------------------------------------------------

def nba_roster(season: str, sleep: float, playoffs: bool = False) -> pd.DataFrame:
    """NBA.com players by team that season (or its playoffs), with names: PLAYER_ID, PLAYER_NAME, TEAM_ID,
    GP, MIN, AST, FGA, PTS. Cached in nba_player_team_names.parquet (one request to NBA.com's game log)."""
    out_dir = os.path.join(RAW_ROOT, season, "playoffs" if playoffs else "regular")
    path = os.path.join(out_dir, "nba_player_team_names.parquet")
    if os.path.exists(path):
        return pd.read_parquet(path)
    from nba_api.stats.endpoints import leaguegamelog
    from scripts.ingest.nba_playtypes import with_retries

    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(
            season=season, season_type_all_star="Playoffs" if playoffs else "Regular Season",
            player_or_team_abbreviation="P",
        ).get_data_frames()[0]

    log = with_retries(_call, f"NBA player game log {season}", attempts=5)
    time.sleep(sleep)
    names = log.sort_values("GAME_DATE").groupby("PLAYER_ID")["PLAYER_NAME"].last()
    out = (log.groupby(["PLAYER_ID", "TEAM_ID", "TEAM_ABBREVIATION"], as_index=False)
              .agg(GP=("GAME_ID", "nunique"), MIN=("MIN", "sum"), AST=("AST", "sum"),
                   FGA=("FGA", "sum"), PTS=("PTS", "sum")))
    out.insert(1, "PLAYER_NAME", out["PLAYER_ID"].map(names))
    os.makedirs(out_dir, exist_ok=True)
    out.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    return out


def nba_preseason(season: str, sleep: float) -> pd.DataFrame:
    """NBA.com preseason shots and assists by player and team (PLAYER_ID, TEAM_ID, GP, FGA, AST), for
    scripts/qa/check_synergy_archive.py's preseason check. Cached in nba_preseason_player_team.parquet."""
    path = os.path.join(RAW_ROOT, season, "regular", "nba_preseason_player_team.parquet")
    if os.path.exists(path):
        return pd.read_parquet(path)
    from nba_api.stats.endpoints import leaguegamelog
    from scripts.ingest.nba_playtypes import with_retries

    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(
            season=season, season_type_all_star="Pre Season", player_or_team_abbreviation="P",
        ).get_data_frames()[0]

    log = with_retries(_call, f"NBA preseason game log {season}", attempts=5)
    time.sleep(sleep)
    out = log.groupby(["PLAYER_ID", "TEAM_ID"], as_index=False).agg(
        GP=("GAME_ID", "nunique"), FGA=("FGA", "sum"), AST=("AST", "sum"))
    out.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    return out


# Seasons the archive holds only part of, and the last game date it covers. 2023-24 was downloaded
# around March 21, 2024: every team's first 67 to 70 games, through March 20 less four games played
# late that night.
PARTIAL_SEASONS = {"2023-24": "2024-03-20"}


def coverage(season: str, team: pd.DataFrame, sleep: float) -> pd.DataFrame:
    """For a partial season: each player's minutes with each team in the games Synergy covers
    (PLAYER_ID, TEAM_ID, MIN, MIN_COVERED, GP, GP_COVERED). Synergy's team files give each team's
    games covered (N); they're the team's first N games by date. Staging uses MIN_COVERED / MIN to
    estimate his possessions after the cutoff (scripts/stage/fill_playtypes.py)."""
    from nba_api.stats.endpoints import leaguegamelog
    from scripts.ingest.nba_playtypes import with_retries

    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(
            season=season, season_type_all_star="Regular Season", player_or_team_abbreviation="P",
        ).get_data_frames()[0]

    log = with_retries(_call, f"NBA player game log {season}", attempts=5)
    time.sleep(sleep)
    games = (log.drop_duplicates(["TEAM_ID", "GAME_ID"]).sort_values(["GAME_DATE", "GAME_ID"])
                .assign(n=lambda d: d.groupby("TEAM_ID").cumcount() + 1)[["TEAM_ID", "GAME_ID", "n"]])
    covered_n = team[team["PLAY_TYPE"] == "Overall"].set_index("TEAM_ID")["GP"]
    log = log.merge(games, on=["TEAM_ID", "GAME_ID"])
    log["covered"] = log["n"] <= log["TEAM_ID"].map(covered_n)
    out = (log.assign(MIN_C=log["MIN"].where(log["covered"], 0.0), GP_C=log["covered"].astype(int))
              .groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)
              .agg(MIN=("MIN", "sum"), MIN_COVERED=("MIN_C", "sum"), GP=("GAME_ID", "nunique"),
                   GP_COVERED=("GP_C", "sum")))
    last = log.loc[log["covered"], "GAME_DATE"].max()
    if str(last)[:10] != PARTIAL_SEASONS[season]:
        raise ValueError(f"{season}: Synergy's games run to {last}, expected {PARTIAL_SEASONS[season]}")
    return out


def load_aliases() -> tuple[dict[str, str], dict[str, str]]:
    """({synergy key: player_key}, {NBA.com key: player_key}) from mappings/player_aliases.csv."""
    a = pd.read_csv(ALIASES_PATH, dtype=str)
    syn = a[a["source"] == "syn"]
    nba = a[a["source"] == "nba"]
    return (dict(zip(syn["source_key"], syn["player_key"])), dict(zip(nba["source_key"], nba["player_key"])))


def load_overrides() -> pd.DataFrame:
    """Hand fixes for names Synergy spells differently from NBA.com: season, synergy_name, team,
    PLAYER_ID (season blank = every season, team blank = every team)."""
    if not os.path.exists(OVERRIDES_PATH):
        return pd.DataFrame(columns=["season", "synergy_name", "team", "PLAYER_ID"])
    return pd.read_csv(OVERRIDES_PATH, dtype={"season": str, "team": str, "PLAYER_ID": "Int64"}).fillna(
        {"season": "", "team": ""})


class Matcher:
    """Finds the NBA.com PLAYER_ID for a Synergy name on a team in one season."""

    def __init__(self, season: str, roster: pd.DataFrame, syn_alias: dict, nba_alias: dict,
                 overrides: pd.DataFrame):
        self.season = season
        r = roster.copy()
        r["key"] = r["PLAYER_NAME"].map(lambda n: nba_alias.get(make_key(n), make_key(n)))
        self.roster = r
        self.by_key_team = {(k, t): pid for k, t, pid in zip(r["key"], r["TEAM_ID"], r["PLAYER_ID"])}
        self.ids_by_key = r.groupby("key")["PLAYER_ID"].unique().to_dict()
        self.syn_alias = syn_alias
        ov = overrides[overrides["season"].isin([season, ""])]
        self.overrides = {(make_key(n), t): int(p) for n, t, p in zip(ov["synergy_name"], ov["team"], ov["PLAYER_ID"])}
        self.cache: dict[tuple[str, int], tuple[int | None, str]] = {}

    def match(self, name: str, team_id: int, team_name: str) -> tuple[int | None, str]:
        ck = (name, team_id)
        if ck in self.cache:
            return self.cache[ck]
        raw = make_key(name)
        key = self.syn_alias.get(raw, raw)
        if (raw, team_name) in self.overrides or (raw, "") in self.overrides:
            res = (self.overrides.get((raw, team_name), self.overrides.get((raw, ""))), "override")
        elif (key, team_id) in self.by_key_team:
            res = (int(self.by_key_team[(key, team_id)]), "name_team")
        elif len(self.ids_by_key.get(key, [])) == 1:
            res = (int(self.ids_by_key[key][0]), "name_other_team")
        else:
            res = self._fuzzy(key, team_id)
        self.cache[ck] = res
        return res

    def _fuzzy(self, key: str, team_id: int) -> tuple[int | None, str]:
        """A close name on the same team, when exactly one player there is close."""
        same = self.roster[self.roster["TEAM_ID"] == team_id]
        scores = [(difflib.SequenceMatcher(None, key, k).ratio(), pid) for k, pid in zip(same["key"], same["PLAYER_ID"])]
        close = [pid for s, pid in scores if s >= 0.85]
        if len(close) == 1:
            return int(close[0]), "fuzzy"
        return None, "unmatched"


# --- Reading one season ----------------------------------------------------------------------

def tidy_player(df: pd.DataFrame, cols: dict, tids: dict, matcher: Matcher, season: str) -> pd.DataFrame:
    out = pd.DataFrame({"SEASON": season, "SYNERGY_NAME": df["Player"].astype(str), "TEAM_NAME": df["Team"]})
    out["TEAM_ID"] = out["TEAM_NAME"].map(tids)
    if out["TEAM_ID"].isna().any():
        raise ValueError(f"{season}: unknown team names {sorted(out.loc[out.TEAM_ID.isna(), 'TEAM_NAME'].unique())}")
    out["TEAM_ID"] = out["TEAM_ID"].astype("int64")
    m = [matcher.match(n, t, tn) for n, t, tn in zip(out["SYNERGY_NAME"], out["TEAM_ID"], out["TEAM_NAME"])]
    out["PLAYER_ID"] = pd.array([p for p, _ in m], dtype="Int64")
    out["MATCH"] = [how for _, how in m]
    names = matcher.roster.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["PLAYER_NAME"]
    out["PLAYER_NAME"] = out["PLAYER_ID"].map(names)
    for src, dst in cols.items():
        out[dst] = pd.to_numeric(df[src], errors="coerce")
    return out


def add_play_counts(d: pd.DataFrame) -> pd.DataFrame:
    """Counts from Synergy's percentages (given to 0.1 points, so exact to the play up to 1,000 plays)."""
    for pct, cnt in [("TOV_PCT", "TOV"), ("FT_POSS_PCT", "FT_POSS"), ("SF_POSS_PCT", "SF_POSS"),
                     ("SCORE_POSS_PCT", "SCORE_POSS")]:
        d[cnt] = (d[pct] * d["POSS"] / 100).round().astype("Int64")
    d["FTA_EST"] = d["FTA_PER_FGA"] * d["FGA"]  # FTA/FGA is given to 0.01, so this is approximate
    return d


PLAY_SUM = ["GP", "POSS", "PTS", "FGA", "FGM", "FGMX", "FG2A", "FG2M", "FG3A", "FG3M", "TOV", "FT_POSS",
            "SF_POSS", "SCORE_POSS", "FTA_EST"]
ASSIST_SUM = ["GP", "POSS", "AST", "AST2", "AST3", "AST_PTS", "TOV_EST"]


def combine_stints(d: pd.DataFrame, by: list[str], sums: list[str]) -> pd.DataFrame:
    """Synergy lists separate stints with the same team on separate rows (Chris Johnson's two spells
    with Utah in 2014-15). NBA.com sums them, so we do too: one row per player, team and `by`.
    Rows we couldn't match stay apart by Synergy name. N_ROWS says how many rows went into each."""
    d = d.copy()
    d["_who"] = d["PLAYER_ID"].astype("string").fillna("syn:" + d["SYNERGY_NAME"])
    first = ["SEASON", "SYNERGY_NAME", "TEAM_NAME", "PLAYER_ID", "MATCH", "PLAYER_NAME"]
    out = (d.groupby(["_who", "TEAM_ID"] + by, as_index=False, dropna=False, sort=False)
            .agg(**{c: (c, "first") for c in first}, **{c: (c, "sum") for c in sums}, N_ROWS=("SEASON", "size")))
    return out.drop(columns="_who")


def play_pcts(d: pd.DataFrame) -> pd.DataFrame:
    """Synergy's rates, recomputed from the counts so they stay right after combining stints."""
    poss = d["POSS"].where(d["POSS"] > 0)
    d["PPP"] = d["PTS"] / poss
    for cnt in ["TOV", "FT_POSS", "SF_POSS", "SCORE_POSS"]:
        d[f"{cnt}_PCT"] = 100 * d[cnt] / poss
    return d


def read_season(z: zipfile.ZipFile, season: str, folder: str, tids: dict, matcher: Matcher,
                playoffs: bool = False):
    """Playoff files differ: no two/three split or Score% and FTA/FGA (threes are worked out from eFG%,
    which is given to 0.1 points), the two transition files' names are swapped ("(1)" holds the plays),
    and the only team file is transition."""
    kind = "Playoffs" if playoffs else "Regular Season"
    frames = []
    for part, code in PLAYER_PLAY_FILES.items():
        swap = playoffs and part == "Transition"
        path = find_file(z, folder, part, "Player", "(1)" if swap else "", kind)
        if path is None:
            continue
        raw = read_csv(z, path)
        d = tidy_player(raw, {k: v for k, v in PLAY_COLS.items() if k in raw.columns}, tids, matcher, season)
        for c in PLAY_COLS.values():
            if c not in d:
                d[c] = float("nan")
        if playoffs:
            efg = pd.to_numeric(raw["eFG%"], errors="coerce")
            d["FG3M"] = (2 * (efg / 100 * d["FGA"] - d["FGM"])).round().clip(lower=0)
            d["FG2M"] = d["FGM"] - d["FG3M"]
        d.insert(4, "PLAY_TYPE", code)
        frames.append(add_play_counts(d))
    plays = play_pcts(combine_stints(pd.concat(frames, ignore_index=True), ["PLAY_TYPE"], PLAY_SUM))

    frames = []
    for part, split in ASSIST_FILES.items():
        one = part == "Transition" and not playoffs   # transition assists: "(1)" in the regular season only
        path = find_file(z, folder, part, "Player", "(1)" if one else "", kind)
        if path is None:
            continue
        d = tidy_player(read_csv(z, path), ASSIST_COLS, tids, matcher, season)
        d.insert(4, "SPLIT", split)
        d["AST2"] = (d["AST2_PCT"] * d["AST"] / 100).round().astype("Int64")
        d["AST3"] = d["AST"] - d["AST2"]
        d["AST_PTS"] = d["PTS_PER_AST"] * d["AST"]  # points per assist is given to 0.001
        d["TOV_EST"] = (d["AST"] / d["AST_PER_TOV"].where(d["AST_PER_TOV"] > 0)).round()  # from Ast/TO, approximate
        frames.append(d)
    assists = combine_stints(pd.concat(frames, ignore_index=True), ["SPLIT"], ASSIST_SUM)
    ast = assists["AST"].where(assists["AST"] > 0)
    assists["AST2_PCT"] = 100 * assists["AST2"] / ast
    assists["PTS_PER_AST"] = assists["AST_PTS"] / ast

    frames = []
    for part, code in TEAM_FILES.items():
        path = find_file(z, folder, part, "Team", "", kind)
        if path is None:
            continue
        raw = read_csv(z, path)
        d = pd.DataFrame({"SEASON": season, "TEAM_NAME": raw["Team"], "TEAM_ID": raw["Team"].map(tids).astype("int64"),
                          "PLAY_TYPE": code})
        for src, dst in PLAY_COLS.items():
            d[dst] = pd.to_numeric(raw[src], errors="coerce") if src in raw.columns else float("nan")
        # 2006-07's team files are per-game averages, not totals: about 100 plays a team, not 8,000
        d["PER_GAME_SOURCE"] = bool(d["POSS"].median() < 500)
        if d["PER_GAME_SOURCE"].iloc[0]:
            for c in ["POSS", "PTS", "FGA", "FGM", "FGMX", "FG2A", "FG2M", "FG3A", "FG3M"]:
                d[c] = (d[c] * d["GP"]).round()
        frames.append(add_play_counts(d))
    team = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return plays, assists, team


def write(df: pd.DataFrame, season: str, name: str, playoffs: bool = False) -> str:
    out_dir = os.path.join(RAW_ROOT, season, "playoffs" if playoffs else "regular")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, name)
    df.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    return path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--zip", required=True, help="path to the Synergy archive zip")
    ap.add_argument("--seasons", nargs="*", help="e.g. 2013-14 (default: all in the archive)")
    ap.add_argument("--sleep", type=float, default=1.5, help="seconds between NBA.com requests")
    ap.add_argument("--playoffs", action="store_true", help="read the playoffs files (Synergy Playoff Scrapes)")
    args = ap.parse_args()
    po = args.playoffs

    z = zipfile.ZipFile(args.zip)
    seasons = archive_playoff_seasons(z) if po else archive_seasons(z)
    if args.seasons:
        missing = sorted(set(args.seasons) - set(seasons))
        if missing:
            raise SystemExit(f"not in the archive: {missing}")
        seasons = {s: seasons[s] for s in args.seasons}
    tids = team_ids()
    syn_alias, nba_alias = load_aliases()
    overrides = load_overrides()

    report = json.load(open(REPORT_PATH)) if os.path.exists(REPORT_PATH) else {}
    for season, folder in seasons.items():
        roster = nba_roster(season, args.sleep, po)
        if not po:
            nba_preseason(season, args.sleep)
        matcher = Matcher(season, roster, syn_alias, nba_alias, overrides)
        plays, assists, team = read_season(z, season, folder, tids, matcher, po)
        rows = pd.concat([plays[["SYNERGY_NAME", "TEAM_NAME", "MATCH", "PLAYER_NAME", "POSS"]],
                          assists[["SYNERGY_NAME", "TEAM_NAME", "MATCH", "PLAYER_NAME", "POSS"]]])
        pairs = rows.groupby(["SYNERGY_NAME", "TEAM_NAME", "MATCH"], as_index=False).agg(
            PLAYER_NAME=("PLAYER_NAME", "first"), POSS=("POSS", "max"))

        # Keep only players NBA.com lists on that team in the regular season (the playoffs, for playoff
        # files). The rest are a few plays
        # a season, mostly before 2009-10: about half are players who appeared only in that team's
        # preseason (Jason Collier, 2005-06), the rest plays Synergy put on the wrong player.
        on_team = set(zip(roster["PLAYER_ID"].astype("int64"), roster["TEAM_ID"].astype("int64")))
        dropped = []
        for name, df in [("plays", plays), ("assists", assists)]:
            keep = pd.Series([pd.notna(p) and (int(p), int(t)) in on_team for p, t in zip(df["PLAYER_ID"], df["TEAM_ID"])],
                             index=df.index)
            dropped.append(df.loc[~keep].assign(TABLE=name))
            if name == "plays":
                plays = df[keep].reset_index(drop=True)
            else:
                assists = df[keep].reset_index(drop=True)
        dropped = pd.concat(dropped)
        nba_plays = dropped[(dropped.TABLE == "plays") & ~dropped.PLAY_TYPE.isin(
            ["IsolationWithPasses", "PRBallHandlerWithPasses", "PostupWithPasses", "HalfCourtOverall"])]
        drop_list = (dropped.groupby(["SYNERGY_NAME", "TEAM_NAME", "MATCH"], as_index=False)
                     .agg(PLAYER_NAME=("PLAYER_NAME", "first"))
                     .merge(nba_plays.groupby(["SYNERGY_NAME", "TEAM_NAME"]).agg(PLAYS=("POSS", "sum"), FGA=("FGA", "sum")),
                            on=["SYNERGY_NAME", "TEAM_NAME"], how="left").fillna({"PLAYS": 0, "FGA": 0}))

        for df, name in [(plays, "synergy_playtypes.parquet"), (assists, "synergy_assists.parquet"),
                         (team, "synergy_playtypes_team.parquet")]:
            write(df, season, name, po)
        if season in PARTIAL_SEASONS and not po:
            cov = coverage(season, team, args.sleep)
            write(cov, season, "synergy_coverage.parquet")
            print(f"[OK] {season}: Synergy covers {cov.MIN_COVERED.sum() / cov.MIN.sum():.1%} of minutes "
                  f"(games through {PARTIAL_SEASONS[season]})")
        report[f"{season} playoffs" if po else season] = {
            "dropped_rows": int(len(drop_list)), "dropped_plays": int(drop_list.PLAYS.sum()),
            "dropped": drop_list.to_dict("records"),
            "player_team_rows": int(len(pairs)),
            "by_match": pairs["MATCH"].value_counts().to_dict(),
            "unmatched": pairs.loc[pairs.MATCH == "unmatched", ["SYNERGY_NAME", "TEAM_NAME", "POSS"]].to_dict("records"),
            "fuzzy": pairs.loc[pairs.MATCH == "fuzzy", ["SYNERGY_NAME", "TEAM_NAME", "PLAYER_NAME"]].to_dict("records"),
            "other_team": pairs.loc[pairs.MATCH == "name_other_team",
                                    ["SYNERGY_NAME", "TEAM_NAME", "PLAYER_NAME"]].to_dict("records"),
        }
        rk = f"{season} playoffs" if po else season
        print(f"[OK] {rk}: {len(plays)} play-type rows, {len(assists)} assist rows, {len(team)} team rows; "
              f"matches {report[rk]['by_match']}; dropped {len(drop_list)} player-team rows "
              f"({int(drop_list.PLAYS.sum())} plays) not on NBA.com's roster")
    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    with open(REPORT_PATH, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, ensure_ascii=False)
    print(f"[OK] Wrote {REPORT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
