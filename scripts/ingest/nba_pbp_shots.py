"""
scripts/ingest/nba_pbp_shots.py

Fetches NBA.com's play-by-play for every game of a season and writes one row per field-goal attempt:
shooter, distance, made, 2pt/3pt, assister, shot description and, where NBA.com has them, tags
(fastbreak, 2ndchance, fromturnover, pointsinthepaint). Used to check and constrain the shot-zone
estimate by play type (docs/calculation_spec.md, "Shot zones by context").

Sources, per game (one request):
    2019-20 on:  https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json
        assister ID, shot type and descriptor ("Layup" / "driving"), tags
    before, and 2019-20 on for the few games missing from the live feed (403):  stats.nba.com playbyplayv3
        shot description ("Driving Layup Shot"); assister by name in the text, matched to a player his
        team used in the game (player game log); no tags. Fast break and second chance can be worked out later from the
        order of plays, so every action of the game is cached, not just shots.
Game list and team FGA per game: leaguegamelog (one request; one more for the player game log before 2019-20).

Each game's actions are cached under assets/data/raw/{season}/{season_type_slug}/pbp_games/{game_id}.csv,
so a rerun only fetches games it doesn't have. Requests are spaced (SLEEP_STATS, SLEEP_CDN) and retried
with growing waits; after MAX_CONSECUTIVE_FAILS failed games in a row the run stops (likely rate
limited) and can be restarted later where it left off.

Output:
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_shots.parquet
        One row per shot. Columns: game_id, event_num, period, clock, shooter_id, team_id, made, three,
        shot_distance, assist_id, action_type, sub_type, descriptor, qualifiers, source
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_special_ft.parquet
        Technical, flagrant, away-from-play, clear-path and take free throws per shooter, team and kind.
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_passing_ft.parquet
        And-ones after each passer's assists (the shooter fouled on a made shot): PLAYER_ID (passer),
        TEAM_ID, and1 (trips), and1_ftm (free throws made).
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_ft_values.json
        League values for free throws in passing: points per shooting-foul trip after a missed shot
        (2- and 3-shot trips) and points per and-one free throw (docs/calculation_spec.md, passing).
    reports/nba_pbp_shots_{season}_{season_type_slug}.json

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_pbp_shots.py --season 2016-17 --season-type "Regular Season"
    .venv/Scripts/python.exe scripts/ingest/nba_pbp_shots.py --season 2016-17 --season-type "Regular Season" --max-games 5
"""

import argparse
import io
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from typing import Callable, TypeVar

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
import requests
from nba_api.stats.endpoints import leaguegamelog, playbyplayv3
from nba_api.stats.library.http import STATS_HEADERS

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_tracking_posted import held_back_games  # noqa: E402

LIVE_FIRST_SEASON = "2019-20"   # the live feed returns 403 for earlier games
PBP_URL = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json"
CDN_HEADERS = {**{k: v for k, v in STATS_HEADERS.items() if k != "Host"}, "Origin": "https://www.nba.com"}
SLEEP_STATS = 1.0               # seconds between stats.nba.com requests
SLEEP_CDN = 0.3                 # seconds between cdn.nba.com requests
MAX_CONSECUTIVE_FAILS = 5
MIN_GAME_COVERAGE = 0.99        # share of games that must be fetched
FGA_GAME_TOLERANCE = 2          # shots a game's count may differ from the teams' box-score FGA
MIN_FGA_CLOSE = 0.99            # share of games within that tolerance
MAX_FGA_TOTAL_GAP = 0.001       # season shot total vs box-score FGA total
AST_SHARE_RANGE = (0.50, 0.70)  # assisted share of made shots
MIN_ASSIST_MATCH = 0.98         # share of assisted makes whose assister is identified (playbyplayv3)
FGM_GAME_TOLERANCE = 1          # makes a game's count may differ from the teams' box-score FGM
MAX_AST_TOTAL_GAP = 0.02        # season assisted makes vs box-score assists

ACTION_COLS = ["game_id", "action_number", "period", "clock", "team_id", "person_id", "player_name",
               "action_type", "sub_type", "descriptor", "qualifiers", "shot_distance", "shot_result",
               "is_field_goal", "three", "assist_id", "assist_name", "possession", "description", "source"]
SHOT_COLS = ["game_id", "event_num", "period", "clock", "shooter_id", "team_id", "made", "three",
             "shot_distance", "assist_id", "action_type", "sub_type", "descriptor", "qualifiers", "source"]
AST_RE = re.compile(r"\(([^()]+?) \d+ AST\)")

T = TypeVar("T")


class PbpShotsError(RuntimeError):
    pass


class NotOnLiveFeed(RuntimeError):
    """
    The live feed can't be used for this game; use playbyplayv3. Three cases, all seen in 2019-20:
    no file (403 while other games load), a broken file (not valid JSON), or a file cut short
    (shot count more than FGA_GAME_TOLERANCE off the box score).
    """


def with_retries(fn: Callable[[], T], label: str, attempts: int = 5) -> T:
    last_err: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            return fn()
        except NotOnLiveFeed:
            raise
        except Exception as e:
            last_err = e
            if i == attempts:
                break
            wait = 15 * i
            print(f"[WARN] {label} failed (attempt {i}/{attempts}): {e}")
            print(f"[WARN] Waiting {wait}s then retrying...", flush=True)
            time.sleep(wait)
    assert last_err is not None
    raise last_err


def fetch_game_list(season: str, season_type: str) -> pd.DataFrame:
    """One row per game: game_id, game_date, home_team_id, and both teams' box-score fga, fgm and ast."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="T", timeout=60).get_data_frames()[0]
    df = with_retries(_call, f"game list {season}")
    df["home"] = df["MATCHUP"].str.contains(" vs. ", regex=False)
    g = (df.groupby("GAME_ID", as_index=False)
           .agg(game_date=("GAME_DATE", "first"), fga=("FGA", "sum"), fgm=("FGM", "sum"), ast=("AST", "sum"))
           .rename(columns={"GAME_ID": "game_id"}))
    g["home_team_id"] = g["game_id"].map(df[df["home"]].set_index("GAME_ID")["TEAM_ID"]).astype("Int64")
    return g.sort_values("game_id").reset_index(drop=True)


def write_games(games: pd.DataFrame, raw_dir: str) -> None:
    """nba_games.parquet: game_id, game_date, home_team_id (the arena, whose scorekeepers describe the shots)."""
    path = os.path.join(raw_dir, "nba_games.parquet")
    games[["game_id", "game_date", "home_team_id"]].to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)


def fetch_live(game_id: str) -> pd.DataFrame:
    def _call() -> dict:
        r = requests.get(PBP_URL.format(game_id=game_id), headers=CDN_HEADERS, timeout=60)
        if r.status_code == 403:
            raise NotOnLiveFeed(f"{game_id}: not on the live feed")
        r.raise_for_status()
        try:
            return r.json()
        except ValueError:
            raise NotOnLiveFeed(f"{game_id}: broken live-feed file")
    acts = (with_retries(_call, f"live play-by-play {game_id}").get("game") or {}).get("actions", [])
    time.sleep(SLEEP_CDN)
    rows = [{
        "game_id": game_id, "action_number": a.get("actionNumber"), "period": a.get("period"),
        "clock": a.get("clock"), "team_id": a.get("teamId"), "person_id": a.get("personId"),
        "player_name": a.get("playerName"), "action_type": a.get("actionType"), "sub_type": a.get("subType"),
        "descriptor": a.get("descriptor"), "qualifiers": "|".join(a.get("qualifiers") or []),
        "shot_distance": a.get("shotDistance"), "shot_result": a.get("shotResult"),
        "is_field_goal": a.get("isFieldGoal"), "three": a.get("actionType") == "3pt",
        "assist_id": a.get("assistPersonId"), "assist_name": a.get("assistPlayerNameInitial"),
        "possession": a.get("possession"), "description": a.get("description"), "source": "live",
    } for a in acts]
    return pd.DataFrame(rows, columns=ACTION_COLS)


_SUFFIXES = {"jr", "sr", "ii", "iii", "iv", "v"}


def _tokens(name: str) -> list[str]:
    """Plain-ASCII lower-case name parts without periods or suffixes: "Jimmy Butler III" -> [jimmy, butler]."""
    plain = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode().lower()
    return [t for t in plain.replace(".", " ").replace(",", " ").split() if t not in _SUFFIXES]


# Names the old play-by-play text uses that no longer match NBA.com's player name
_OLD_NAMES = {"kanter": "freedom",      # Enes Kanter, now Enes Freedom
              "mcclellan": "mac"}       # Sheldon McClellan, listed as Sheldon Mac


def _suffixes(name: str) -> set[str]:
    return {w.lower().strip(".,") for w in str(name).split()} & _SUFFIXES


def match_assister(text: str, team_players: list[tuple[int, str]]) -> int | None:
    """
    The assister's ID from the name in playbyplayv3's text, among the players his team used in the game
    (from the season's player game log). None unless exactly one player matches. In order:
      1. the end of his full name, with his first initial when the text gives one
         ("Butler", "D. Williams", "Vucevic");
      2. the text's first word as the start of his first name ("Je. Green", "JR. Smith", "Marc Morris"
         for Marcus, "Mark Morris" for Markieff);
      3. a single name anywhere in his full name ("Zhou" for Zhou Qi), or his old name ("Kanter").
    A suffix in the text after the first word ("Morris Sr.", "Jackson Jr.", "Williams III") picks between
    players with the same name.
    """
    t = _tokens(text)
    if not t:
        return None
    words = str(text).split()
    suffix = _suffixes(" ".join(words[1:]))
    players = [(pid, _tokens(full), _suffixes(full)) for pid, full in team_players]

    def one(hits: list) -> int | None:
        if len(hits) > 1 and suffix:
            hits = [h for h in hits if suffix <= h[2]]
        ids = {h[0] for h in hits}
        return ids.pop() if len(ids) == 1 else None

    initial = t[0] if len(t) > 1 and len(t[0]) == 1 else None
    last = t[1:] if initial else t
    hit = one([p for p in players if p[1][-len(last):] == last and (initial is None or p[1][0].startswith(initial))])
    if hit is not None:
        return hit
    if len(words) > 1:
        start = re.sub(r"[^a-z]", "", unicodedata.normalize("NFKD", words[0]).encode("ascii", "ignore").decode().lower())
        rest = _tokens(" ".join(words[1:]))
        if start and rest:
            hit = one([p for p in players if len(p[1]) > len(rest) and p[1][-len(rest):] == rest
                       and "".join(p[1][:-len(rest)]).startswith(start)])
            if hit is not None:
                return hit
    if len(t) == 1:
        name = _OLD_NAMES.get(t[0], t[0])
        return one([p for p in players if name in p[1]])
    return None


def fetch_rosters(season: str, season_type: str) -> dict[str, dict[int, list[tuple[int, str]]]]:
    """game_id -> team_id -> [(player_id, full name)] for every player who played, from the player game log."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="P", timeout=60).get_data_frames()[0]
    log = with_retries(_call, f"player game log {season}")
    out: dict[str, dict[int, list[tuple[int, str]]]] = {}
    for r in log[["GAME_ID", "TEAM_ID", "PLAYER_ID", "PLAYER_NAME"]].itertuples(index=False):
        out.setdefault(r.GAME_ID, {}).setdefault(int(r.TEAM_ID), []).append((int(r.PLAYER_ID), r.PLAYER_NAME))
    return out


def fetch_v3(game_id: str, roster: dict[int, list[tuple[int, str]]]) -> pd.DataFrame:
    def _call() -> pd.DataFrame:
        return playbyplayv3.PlayByPlayV3(game_id=game_id, timeout=60).get_data_frames()[0]
    df = with_retries(_call, f"playbyplayv3 {game_id}")
    time.sleep(SLEEP_STATS)
    desc = df["description"].fillna("").astype(str)
    out = pd.DataFrame({
        "game_id": game_id, "action_number": df["actionNumber"], "period": df["period"], "clock": df["clock"],
        "team_id": df["teamId"], "person_id": df["personId"], "player_name": df["playerName"],
        "action_type": df["actionType"], "sub_type": df["subType"], "descriptor": None, "qualifiers": "",
        "shot_distance": df["shotDistance"], "shot_result": df["shotResult"], "is_field_goal": df["isFieldGoal"],
        "three": df["shotValue"] == 3, "assist_id": None,
        "assist_name": desc.str.extract(AST_RE, expand=False), "possession": None, "description": desc,
        "source": "playbyplayv3",
    })
    out["assist_id"] = [match_assister(n, roster.get(int(t), [])) if isinstance(n, str) and pd.notna(t) else None
                        for t, n in zip(out["team_id"], out["assist_name"])]
    return out[ACTION_COLS]


def shots_from_actions(a: pd.DataFrame, source: str) -> pd.DataFrame:
    """
    source: used for cached games saved before the cache had a source column.
    A shot is a 2pt or 3pt action; the live feed leaves isFieldGoal blank in some 2019-20 games.
    """
    fg = a[(a["is_field_goal"] == 1) | a["action_type"].isin(["2pt", "3pt"])]
    return pd.DataFrame({
        "game_id": fg["game_id"].astype(str).str.zfill(10), "event_num": fg["action_number"],
        "period": fg["period"], "clock": fg["clock"], "shooter_id": fg["person_id"], "team_id": fg["team_id"],
        "made": (fg["shot_result"] == "Made").astype(int), "three": fg["three"].astype(bool),
        "shot_distance": fg["shot_distance"], "assist_id": pd.to_numeric(fg["assist_id"], errors="coerce").astype("Int64"),
        "action_type": fg["action_type"], "sub_type": fg["sub_type"], "descriptor": fg["descriptor"],
        "qualifiers": fg["qualifiers"].fillna(""),
        "source": fg["source"].fillna(source) if "source" in fg else source,
    }, columns=SHOT_COLS)


SPECIAL_FT_KINDS = {   # label in the live feed's descriptor / in playbyplayv3's subType -> kind
    "technical": "technical", "flagrant": "flagrant", "away-from-play": "away_from_play",
    "awayfromplay": "away_from_play", "clear-path": "clear_path", "clearpath": "clear_path",
    "clear path": "clear_path", "transition take": "take", "away from play": "away_from_play",
}
SPECIAL_FT_COLS = ["PLAYER_ID", "TEAM_ID", "kind", "FTA", "FTM", "trips"]


def special_free_throws(a: pd.DataFrame) -> pd.DataFrame:
    """
    Free throws from technical, flagrant, away-from-play, clear-path and transition take fouls, per
    shooter x team x kind: attempts, makes, and trips (one per foul: the "1 of N" free throw).
    The live feed names the kind in descriptor and the result in shot_result; playbyplayv3 puts it
    in subType ("Free Throw Flagrant 1 of 2") and marks a miss with "MISS" in the description.
    An unlabelled free throw takes the kind of the last non-technical foul before it (the live feed
    stopped labelling take and away-from-play free throws in 2026-27; in 2025-26, when both were
    labelled, the foul gave the same kind for all but 3 of 270 such free throws).
    """
    is_ft = a["action_type"].astype(str).str.lower().str.replace(" ", "") == "freethrow"
    if not is_ft.any():
        return pd.DataFrame(columns=SPECIAL_FT_COLS)
    a = a.sort_values("action_number")
    ft = a[is_ft.reindex(a.index)]
    label = ft["descriptor"].astype("string").str.lower()
    v3 = ft["sub_type"].astype("string").str.lower().str.extract(r"free throw (.+?)(?: \d of \d)?$")[0]
    kind = label.fillna(v3).map(SPECIAL_FT_KINDS)

    fouls = a[(a["action_type"].astype(str).str.lower() == "foul")
              & ~a["sub_type"].astype(str).str.lower().str.contains("technical")]
    foul_kind = (fouls["descriptor"].astype("string").fillna(fouls["sub_type"].astype("string"))
                 .str.lower().map(SPECIAL_FT_KINDS).where(lambda k: k.isin(["take", "clear_path",
                                                                            "away_from_play"])))
    last = pd.merge_asof(ft[["action_number"]].reset_index(),
                         pd.DataFrame({"action_number": fouls["action_number"], "fk": foul_kind}),
                         on="action_number", direction="backward", allow_exact_matches=False)
    kind = kind.fillna(pd.Series(last["fk"].to_numpy(), index=ft.index))

    made_live = ft["shot_result"].astype("string").str.contains("Made")
    made = made_live.where(ft["shot_result"].notna(),
                           ~ft["description"].astype("string").str.startswith("MISS")).fillna(False)
    first = ft["sub_type"].astype("string").str.contains(r"1 ?of ?\d", regex=True).fillna(False)
    out = pd.DataFrame({"PLAYER_ID": pd.to_numeric(ft["person_id"], errors="coerce"),
                        "TEAM_ID": pd.to_numeric(ft["team_id"], errors="coerce"), "kind": kind,
                        "FTA": 1, "FTM": made.astype(int), "trips": first.astype(int)})
    out = out[out["kind"].notna() & out["PLAYER_ID"].gt(0) & out["TEAM_ID"].notna()]
    out = out.astype({"PLAYER_ID": "int64", "TEAM_ID": "int64"})
    return out.groupby(["PLAYER_ID", "TEAM_ID", "kind"], as_index=False)[["FTA", "FTM", "trips"]].sum()


PASSING_FT_COLS = ["PLAYER_ID", "TEAM_ID", "and1", "and1_ftm"]


def passing_free_throws(a: pd.DataFrame, source: str) -> tuple[pd.DataFrame, dict]:
    """
    Free throws that follow a pass, for one game:
      and-ones: a made shot and a "1 of 1" free throw by the same shooter at the same moment (period and
        clock), counted for the passer of an assisted make, with the free throw made or missed;
      trips: 2- and 3-shot trips, all attempts present, at the same moment as a shooting foul by the
        other team (a foul on a missed shot), with the free throws made.
    Technical, flagrant, away-from-play, clear-path and take free throws are left out (special_free_throws).
    """
    empty = pd.DataFrame(columns=PASSING_FT_COLS)
    is_ft = a["action_type"].astype(str).str.lower().str.replace(" ", "") == "freethrow"
    if not is_ft.any():
        return empty, {"trips": 0, "trip_pts": 0, "and1": 0, "and1_ftm": 0}
    ft = a[is_ft]
    label = ft["descriptor"].astype("string").str.lower()
    v3 = ft["sub_type"].astype("string").str.lower().str.extract(r"free throw (.+?)(?: \d of \d)?$")[0]
    special = label.fillna(v3).map(SPECIAL_FT_KINDS).notna()
    made_live = ft["shot_result"].astype("string").str.contains("Made")
    made = made_live.where(ft["shot_result"].notna(),
                           ~ft["description"].astype("string").str.startswith("MISS")).fillna(False).astype(int)
    of = ft["sub_type"].astype("string").str.extract(r"(\d) ?of ?(\d)")
    f = pd.DataFrame({"period": ft["period"], "clock": ft["clock"], "team_id": ft["team_id"],
                      "person_id": ft["person_id"], "n": pd.to_numeric(of[1], errors="coerce"), "made": made})
    f = f[~special & f["n"].notna()]

    sh = shots_from_actions(a, source)
    m = sh[sh["made"] == 1]
    one = f[f["n"] == 1].groupby(["period", "clock", "person_id"])["made"].max()
    keys = list(zip(m["period"], m["clock"], m["shooter_id"]))
    m = m.assign(and1=[k in one.index for k in keys], ftm=[int(one.get(k, 0)) for k in keys])
    a1 = m[m["and1"] & m["assist_id"].notna()]
    per = (pd.DataFrame({"PLAYER_ID": a1["assist_id"].astype("int64"), "TEAM_ID": pd.to_numeric(a1["team_id"]).astype("int64"),
                         "and1": 1, "and1_ftm": a1["ftm"]})
           .groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)[["and1", "and1_ftm"]].sum()
           if len(a1) else empty)

    fouls = a[(a["action_type"].astype(str).str.lower() == "foul")
              & (a["descriptor"].astype(str).str.lower().eq("shooting") | a["sub_type"].astype(str).str.lower().eq("shooting"))]
    teams = [t for t in pd.to_numeric(a["team_id"], errors="coerce").dropna().unique() if t != 0]
    other = {t: next((u for u in teams if u != t), None) for t in teams}
    foul_keys = set(zip(fouls["period"], fouls["clock"], pd.to_numeric(fouls["team_id"], errors="coerce")))
    tr = f[f["n"].isin([2, 3])].groupby(["period", "clock", "person_id", "team_id", "n"])["made"].agg(["sum", "size"]).reset_index()
    tr = tr[(tr["size"] == tr["n"])
            & np.array([(p, c, other.get(pd.to_numeric(t))) in foul_keys
                        for p, c, t in zip(tr["period"], tr["clock"], tr["team_id"])], dtype=bool)]
    return per, {"trips": int(len(tr)), "trip_pts": int(tr["sum"].sum()),
                 "and1": int(len(a1)), "and1_ftm": int(a1["ftm"].sum())}


def write_passing_free_throws(actions: list[pd.DataFrame], source: str, raw_dir: str) -> dict:
    """nba_pbp_passing_ft.parquet (and-ones per passer) and nba_pbp_ft_values.json (league values)."""
    per, tot = [], {"trips": 0, "trip_pts": 0, "and1": 0, "and1_ftm": 0}
    for a in actions:
        p, t = passing_free_throws(a, source)
        if len(p):
            per.append(p)
        for k in tot:
            tot[k] += t[k]
    df = (pd.concat(per, ignore_index=True).groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)[["and1", "and1_ftm"]].sum()
          if per else pd.DataFrame(columns=PASSING_FT_COLS))
    path = os.path.join(raw_dir, "nba_pbp_passing_ft.parquet")
    df.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    values = {**tot,
              "PTS_PER_FT_TRIP": round(tot["trip_pts"] / tot["trips"], 4) if tot["trips"] else None,
              "PTS_PER_AND1_FT": round(tot["and1_ftm"] / tot["and1"], 4) if tot["and1"] else None}
    path = os.path.join(raw_dir, "nba_pbp_ft_values.json")
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(values, fh, indent=2)
    os.replace(path + ".tmp", path)
    return values


def write_special_free_throws(actions: list[pd.DataFrame], raw_dir: str) -> pd.DataFrame:
    """nba_pbp_special_ft.parquet: special_free_throws summed over the season's games."""
    parts = [special_free_throws(a) for a in actions]
    sft = (pd.concat(parts, ignore_index=True).groupby(["PLAYER_ID", "TEAM_ID", "kind"], as_index=False)
           [["FTA", "FTM", "trips"]].sum() if parts else pd.DataFrame(columns=SPECIAL_FT_COLS))
    path = os.path.join(raw_dir, "nba_pbp_special_ft.parquet")
    sft.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    return sft


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2016-17"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    parser.add_argument("--max-games", type=int, default=None, help="fetch at most this many new games (testing)")
    args = parser.parse_args()

    season, season_type = args.season, args.season_type
    slug = "regular" if season_type == "Regular Season" else "playoffs"
    live = season >= LIVE_FIRST_SEASON
    source = "live" if live else "playbyplayv3"
    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)
    game_dir = os.path.join(raw_dir, "pbp_games")
    out_path = os.path.join(raw_dir, "nba_pbp_shots.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", f"nba_pbp_shots_{season}_{slug}.json")
    os.makedirs(game_dir, exist_ok=True)

    games = fetch_game_list(season, season_type)
    # Games NBA.com hasn't posted tracking data for yet (nba_tracking_posted.py) are left out here and
    # in nba_games.parquet, so the play-by-play possessions and league averages leave them out too
    held = held_back_games(raw_dir)
    if held:
        games = games[~games["game_id"].isin(held)].reset_index(drop=True)
        print(f"[INFO] {len(held)} games left out until NBA.com posts their tracking data", flush=True)
    write_games(games, raw_dir)
    rosters = {} if live else fetch_rosters(season, season_type)   # live: fetched on the first missing game
    box_fga = games.set_index("game_id")["fga"]
    box_fgm = games.set_index("game_id")["fgm"]

    def cut_short(a: pd.DataFrame, gid: str) -> bool:
        """Shots or makes off from the box score: a live-feed file cut short, or saved in a format that
        loses the result (some 2019-20 files have ': Made', so every shot read as a miss)."""
        sh = shots_from_actions(a, source)
        return (abs(len(sh) - box_fga[gid]) > FGA_GAME_TOLERANCE
                or abs(int(sh["made"].sum()) - box_fgm[gid]) > FGM_GAME_TOLERANCE)

    todo = [g for g in games["game_id"] if not os.path.exists(os.path.join(game_dir, f"{g}.csv"))]
    if live:   # cached live-feed games cut short are fetched again from playbyplayv3
        for g in games["game_id"]:
            path = os.path.join(game_dir, f"{g}.csv")
            if os.path.exists(path):
                a = pd.read_csv(path, dtype={"game_id": str})
                if len(a) == 0 or (("source" not in a or (a["source"] != "playbyplayv3").all()) and cut_short(a, g)):
                    todo.append(g)   # an empty file: saved before its play-by-play was posted
    if args.max_games is not None:
        todo = todo[:args.max_games]
    print(f"[INFO] {season} {season_type}: {len(games)} games, {len(todo)} to fetch from {source}", flush=True)

    fetched = fails = 0
    failed: list[str] = []
    pending: list[str] = []
    for gid in todo:
        try:
            try:
                a = fetch_live(gid) if live else fetch_v3(gid, rosters.get(gid, {}))
                if live and cut_short(a, gid):
                    raise NotOnLiveFeed(f"{gid}: live-feed file cut short")
            except NotOnLiveFeed as e:
                print(f"[INFO] {e}; using playbyplayv3", flush=True)
                if not rosters:
                    rosters = fetch_rosters(season, season_type)
                a = fetch_v3(gid, rosters.get(gid, {}))
                if live and cut_short(a, gid):
                    # neither feed matches the box score yet (a game just played, its play-by-play not
                    # fully posted): leave it unsaved so the next run fetches it again
                    pending.append(gid)
                    print(f"[INFO] {gid}: play-by-play not complete on either feed yet; left for the next run", flush=True)
                    continue
        except Exception as e:
            fails += 1
            failed.append(gid)
            print(f"[WARN] {gid}: giving up for this run ({e})", flush=True)
            if fails >= MAX_CONSECUTIVE_FAILS:
                print(f"[WARN] {fails} games failed in a row; stopping (likely rate limited). Rerun later to resume.")
                break
            time.sleep(60)
            continue
        fails = 0
        path = os.path.join(game_dir, f"{gid}.csv")
        a.to_csv(path + ".tmp", index=False)
        os.replace(path + ".tmp", path)
        fetched += 1
        if fetched % 50 == 0:
            print(f"[INFO] {fetched} of {len(todo)} games fetched...", flush=True)

    have = [g for g in games["game_id"] if os.path.exists(os.path.join(game_dir, f"{g}.csv")) and g not in pending]
    actions = [pd.read_csv(os.path.join(game_dir, f"{g}.csv"), dtype={"game_id": str}) for g in have]
    shots = (pd.concat([shots_from_actions(a, source) for a in actions], ignore_index=True)
             if actions else pd.DataFrame(columns=SHOT_COLS))

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    coverage = len(have) / len(games) if len(games) else 0.0
    per_game = shots.groupby("game_id").size().reindex(have, fill_value=0)   # a game with no shots counts as 0
    box = games.set_index("game_id")["fga"].reindex(per_game.index)
    fga_match = float((per_game == box).mean()) if len(per_game) else 0.0
    fga_close = float(((per_game - box).abs() <= FGA_GAME_TOLERANCE).mean()) if len(per_game) else 0.0
    fga_total_gap = float(abs(per_game.sum() - box.sum()) / box.sum()) if len(per_game) else 0.0
    made_game = shots.groupby("game_id")["made"].sum().reindex(have, fill_value=0)
    box_m = box_fgm.reindex(made_game.index)
    fgm_off = [g for g in made_game.index if abs(made_game[g] - box_m[g]) > FGM_GAME_TOLERANCE]
    ast_game = shots[shots["made"] == 1].groupby("game_id")["assist_id"].count().reindex(have, fill_value=0)
    box_ast = games.set_index("game_id")["ast"].reindex(ast_game.index)
    ast_total_gap = float(abs(ast_game.sum() - box_ast.sum()) / box_ast.sum()) if len(ast_game) else 0.0
    from_v3 = int((shots["source"] == "playbyplayv3").groupby(shots["game_id"]).any().sum()) if live and len(shots) else 0
    makes = shots[shots["made"] == 1]
    ast_share = float(makes["assist_id"].notna().mean()) if len(makes) else 0.0
    v3_actions = [a for a in actions if not live or ("source" in a and (a["source"] == "playbyplayv3").any())]
    if v3_actions:
        txt = pd.concat([a.loc[a["action_type"].isin(["2pt", "3pt"]) | (a["is_field_goal"] == 1),
                               ["assist_name", "assist_id"]] for a in v3_actions])
        named = txt["assist_name"].notna()
        ast_match = float(txt.loc[named, "assist_id"].notna().mean()) if named.any() else 1.0
    else:
        ast_match = 1.0
    complete = args.max_games is None
    if complete and coverage < MIN_GAME_COVERAGE:
        problems.append(f"{coverage:.1%} of games fetched (< {MIN_GAME_COVERAGE:.0%}).")
    if len(per_game) and fga_close < MIN_FGA_CLOSE:
        problems.append(f"Shot count within {FGA_GAME_TOLERANCE} of box-score FGA in {fga_close:.1%} of games "
                        f"(< {MIN_FGA_CLOSE:.0%}).")
    if fga_total_gap > MAX_FGA_TOTAL_GAP:
        problems.append(f"Season shot total differs from box-score FGA by {fga_total_gap:.2%} (> {MAX_FGA_TOTAL_GAP:.1%}).")
    if fgm_off:
        problems.append(f"{len(fgm_off)} games with makes more than {FGM_GAME_TOLERANCE} off the box score "
                        f"(e.g. {', '.join(fgm_off[:5])}).")
    if ast_total_gap > MAX_AST_TOTAL_GAP:
        problems.append(f"Season assisted makes differ from box-score assists by {ast_total_gap:.1%} (> {MAX_AST_TOTAL_GAP:.0%}).")
    if len(makes) and not (AST_SHARE_RANGE[0] <= ast_share <= AST_SHARE_RANGE[1]):
        problems.append(f"Assisted share of makes {ast_share:.1%} outside {AST_SHARE_RANGE}.")
    if ast_match < MIN_ASSIST_MATCH:
        problems.append(f"Assister identified for {ast_match:.1%} of named assists (< {MIN_ASSIST_MATCH:.0%}).")

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "season": season, "season_type": season_type, "source": source,
        "ok": not problems, "games": int(len(games)), "games_fetched": int(len(have)),
        "fetched_this_run": int(fetched), "failed_this_run": failed, "pending_this_run": pending, "games_from_playbyplayv3": from_v3,
        "shots": int(len(shots)), "fga_match_rate": round(fga_match, 4), "fga_within_tolerance_rate": round(fga_close, 4),
        "fga_total_gap": round(fga_total_gap, 6), "games_fgm_off": len(fgm_off),
        "assisted_vs_box_ast": round(float(ast_game.sum() / box_ast.sum()), 4) if len(ast_game) else None,
        "assisted_share_of_makes": round(ast_share, 4), "assister_match_rate": round(ast_match, 4),
        "shots_with_tags": int((shots["qualifiers"] != "").sum()) if len(shots) else 0,
        "problems": problems, "output": out_path.replace("\\", "/"),
    }
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    os.replace(report_path + ".tmp", report_path)

    if problems:
        raise PbpShotsError(f"{season}: " + " | ".join(problems))
    shots.to_parquet(out_path + ".tmp", index=False)
    os.replace(out_path + ".tmp", out_path)
    sft = write_special_free_throws(actions, raw_dir)
    pft = write_passing_free_throws(actions, source, raw_dir)
    print(f"[OK]   {season}: {pft['trips']:,} shooting-foul trips after a miss, {pft['PTS_PER_FT_TRIP']} points each; "
          f"{pft['and1']:,} assisted and-ones, {pft['PTS_PER_AND1_FT']} points per free throw")
    print(f"[OK]   {season}: special free throws made "
          + ", ".join(f"{k} {int(v)}" for k, v in sft.groupby("kind")["FTM"].sum().items()))
    print(f"[OK]   {season}: {len(have)} of {len(games)} games, {len(shots):,} shots, "
          f"{ast_share:.1%} of makes assisted, FGA exact {fga_match:.1%} / within {FGA_GAME_TOLERANCE} {fga_close:.1%}, "
          f"total gap {fga_total_gap:.3%}, makes off in {len(fgm_off)} games, "
          f"assisted makes {ast_game.sum() / box_ast.sum():.1%} of box assists, assister match {ast_match:.1%}"
          + (f", {from_v3} games from playbyplayv3" if from_v3 else ""))
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
