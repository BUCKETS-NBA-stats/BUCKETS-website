"""
scripts/ingest/nba_tracking_posted.py

Which games NBA.com hasn't posted camera-tracking data for yet. The box score and the play-by-play are
up within an hour or two of a game, but the tracking data (passing, touches, catch-and-shoot and
pull-up shots) comes about half a day later (around 10 AM Central the next morning), and now and then
a game takes several days. Counting a game's box score before its passes understates everyone who
played in it, and their numbers move on the next day even if they don't play.

So each run we leave out the games NBA.com hasn't posted tracking data for, from every source, until
it has. A game is left out for at most MAX_HOLD_DAYS days; after that it counts without its tracking
data (a [WARN] names it).

How we find them (a few requests), from each team's games in NBA.com's game log and its games in the
passing data. The newest night: a team's newest game is in the season passing totals if its games
there are more than its games through the night before. Older games: for a team whose games before the
newest night are more than its passing games through the night before, we look back over its games
in the past LOOKBACK_DAYS days, a date at a time, for the dates the passing data doesn't have the team
(older games count anyway, so we don't look further). A game is
left out if either team's passing is missing for it.

Output:
    assets/data/raw/{season}/{season_type_slug}/nba_held_back_games.json
        {"checked_at_utc", "season", "season_type", "games": [{"game_id", "game_date", "teams",
         "missing_for"}], "teams_short_not_found"}; read by held_back_games() below
    reports/nba_tracking_posted.json

Used by (each leaves these games out): run_ingest.py (season totals), nba_playtypes.py (games with
each team), nba_pbp_shots.py (the game list, nba_games.parquet, which the play-by-play possessions and
league averages read), nba_shot_quality.py and nba_opponents.py.

With --need-newest-night the script exits 3 if any game of the newest night has no tracking data yet:
the daily run (scripts/local/update.ps1) then tries again an hour later, until its last try.

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_tracking_posted.py --season 2026-27 --season-type "Regular Season"
    .venv/Scripts/python.exe scripts/ingest/nba_tracking_posted.py --season 2026-27 --season-type "Regular Season" --need-newest-night
"""

import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
from nba_api.stats.endpoints import leaguedashptstats, leaguegamelog

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_playtypes import ensure_dir, with_retries  # noqa: E402

TRACKING_FIRST_SEASON = "2013-14"   # NBA.com's camera tracking starts here
MAX_HOLD_DAYS = 7                   # a game left out longer than this counts without its tracking data
LOOKBACK_DAYS = MAX_HOLD_DAYS + 1   # how far back we look for a team's missing games: one day past the
                                    # hold, so the [WARN] names a game the first day it counts anyway
STALE_HOURS = 24                    # a list checked longer ago than this is ignored (an old season's file)
RECHECK_WAIT = 180                  # seconds before checking again (see main)
NOT_YET = 3                         # exit code with --need-newest-night: the newest night isn't all posted
FILENAME = "nba_held_back_games.json"


def held_back_games(raw_dir: str) -> set[str]:
    """Game IDs (ten digits) the last check left out; empty if there was no check in the last
    STALE_HOURS hours (the daily run checks first, before every ingest)."""
    path = os.path.join(raw_dir, FILENAME)
    if not os.path.exists(path):
        return set()
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(d["checked_at_utc"])).total_seconds() / 3600
    if age > STALE_HOURS:
        print(f"[WARN] {path.replace(chr(92), '/')} was checked {age:.0f} hours ago; no games left out")
        return set()
    return {str(g["game_id"]).zfill(10) for g in d["games"]}


def fetch_team_games(season: str, season_type: str) -> pd.DataFrame:
    """One row per team per game: GAME_ID, GAME_DATE, TEAM_ID, TEAM_ABBREVIATION."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="T", timeout=60).get_data_frames()[0]
    g = with_retries(_call, "NBA team game log")
    g = g[["GAME_ID", "GAME_DATE", "TEAM_ID", "TEAM_ABBREVIATION"]].copy()
    g["GAME_ID"] = g["GAME_ID"].astype(str).str.zfill(10)
    g["GAME_DATE"] = g["GAME_DATE"].astype(str).str[:10]
    return g


def fetch_team_passing(season: str, season_type: str, day: str | None = None,
                       through: str | None = None) -> pd.DataFrame:
    """Each team's passing (TEAM_ID, GP): the season so far, one date (only the teams NBA.com has
    posted for it) or the season through a date."""
    def us(d: str | None) -> str:
        return datetime.strptime(d, "%Y-%m-%d").strftime("%m/%d/%Y") if d else ""
    d_from, d_to = (us(day), us(day)) if day else ("", us(through))

    def _call() -> pd.DataFrame:
        return leaguedashptstats.LeagueDashPtStats(
            season=season, season_type_all_star=season_type, per_mode_simple="Totals",
            pt_measure_type="Passing", player_or_team="Team",
            date_from_nullable=d_from, date_to_nullable=d_to, timeout=60).get_data_frames()[0]
    label = day or (f"{season} through {through}" if through else season)
    return with_retries(_call, f"NBA team passing {label}")


def find_missing(season: str, season_type: str) -> dict:
    """The games whose tracking data NBA.com hasn't posted: held (left out), counted_anyway (older than
    MAX_HOLD_DAYS), plus each team's games short in the season passing totals (short), the older
    shortfall we didn't find in the past LOOKBACK_DAYS days (unexplained), the dates looked at, the
    newest night's date and teams, and the teams whose newest-night passing is posted but not yet in
    the season totals (behind).

    The newest night, team by team: the season passing totals have a team's newest game if its games
    there are more than its games through the night before. Older games: a team's games before the
    newest night against its passing games through the night before; for a team short of games we
    look back over its games in the past LOOKBACK_DAYS days, a date at a time, for the dates the
    passing data doesn't have the team."""
    r = {"held": [], "counted_anyway": [], "unexplained": {}, "short": {}, "dates_checked": [],
         "newest_night": None, "newest_teams": set(), "newest_games": {}, "behind": []}
    if season < TRACKING_FIRST_SEASON:
        return r
    games = fetch_team_games(season, season_type)
    if games.empty:
        return r
    night = r["newest_night"] = games["GAME_DATE"].max()
    abbr = games.drop_duplicates("TEAM_ID").set_index("TEAM_ID")["TEAM_ABBREVIATION"]
    newest = games[games["GAME_DATE"] == night]
    r["newest_teams"] = set(abbr[newest["TEAM_ID"]])
    r["newest_games"] = {abbr[t]: {"game_id": gid, "game_date": night,
                                   "teams": sorted(newest.loc[newest["GAME_ID"] == gid, "TEAM_ABBREVIATION"])}
                         for gid, t in zip(newest["GAME_ID"], newest["TEAM_ID"])}
    gp = games.groupby("TEAM_ID")["GAME_ID"].nunique()

    def passing_gp(**kw) -> pd.Series:
        time.sleep(1)
        p = fetch_team_passing(season, season_type, **kw)
        return p.set_index("TEAM_ID")["GP"].reindex(gp.index).fillna(0).astype(int)

    season_gp = passing_gp()
    gap = gp - season_gp
    r["short"] = {abbr[t]: int(n) for t, n in gap[gap > 0].items()}
    day_before = (date.fromisoformat(night) - timedelta(days=1)).isoformat()
    before = games[games["GAME_DATE"] < night]
    gp_before = before.groupby("TEAM_ID")["GAME_ID"].nunique().reindex(gp.index).fillna(0).astype(int)
    through_gp = passing_gp(through=day_before) if not before.empty else pd.Series(0, index=gp.index)

    posted: dict[str, set[int]] = {}     # date -> teams NBA.com has passing for
    missing: dict[str, set[int]] = {}    # game -> teams whose passing for it is missing

    def posted_on(day: str) -> set[int]:
        if day not in posted:
            time.sleep(1)
            posted[day] = set(fetch_team_passing(season, season_type, day=day)["TEAM_ID"])
            r["dates_checked"].append(day)
        return posted[day]

    # The newest night: in the season totals or not
    for gid, team in zip(newest["GAME_ID"], newest["TEAM_ID"]):
        if season_gp[team] - through_gp[team] < 1:
            missing.setdefault(gid, set()).add(int(team))
            if team in posted_on(night):
                r["behind"].append(abbr[team])

    # Older games
    old_gap = gp_before - through_gp
    earliest = (date.today() - timedelta(days=LOOKBACK_DAYS)).isoformat()
    for team, n in old_gap[old_gap > 0].items():
        found = 0
        recent = before[(before["TEAM_ID"] == team) & (before["GAME_DATE"] >= earliest)]
        for g in recent.sort_values("GAME_DATE", ascending=False).itertuples(index=False):
            if team not in posted_on(g.GAME_DATE):
                missing.setdefault(g.GAME_ID, set()).add(int(team))
                found += 1
                if found == n:
                    break
        if found < n:
            r["unexplained"][abbr[team]] = int(n - found)

    today = date.today()
    for gid in sorted(missing):
        rows = games[games["GAME_ID"] == gid]
        day = rows["GAME_DATE"].iloc[0]
        entry = {"game_id": gid, "game_date": day, "teams": sorted(rows["TEAM_ABBREVIATION"]),
                 "missing_for": sorted(abbr[t] for t in missing[gid])}
        (r["counted_anyway"] if (today - date.fromisoformat(day)).days > MAX_HOLD_DAYS else r["held"]).append(entry)
    r["behind"] = sorted(r["behind"])
    return r


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2026-27"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    parser.add_argument("--need-newest-night", action="store_true",
                        help=f"exit {NOT_YET} if any of the newest night's games has no tracking data yet")
    args = parser.parse_args()

    season, season_type = args.season, args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    out_path = os.path.join(raw_dir, FILENAME)
    report_path = os.path.join(REPO_ROOT, "reports", "nba_tracking_posted.json")
    ensure_dir(raw_dir)
    ensure_dir(os.path.dirname(report_path))

    # For about a minute after NBA.com posts a night, its season totals still lack the night while the
    # night's own numbers have it: check those teams again after RECHECK_WAIT seconds. Still behind,
    # their newest games wait like games not posted
    r = find_missing(season, season_type)
    if r["behind"]:
        print(f"[INFO] {', '.join(r['behind'])}: the newest night's passing is posted but not yet in the "
              f"season totals; checking again in {RECHECK_WAIT} seconds", flush=True)
        time.sleep(RECHECK_WAIT)
        r = find_missing(season, season_type)
        if r["behind"]:
            print(f"[INFO] {', '.join(r['behind'])}: season totals still without the newest night; "
                  "those games are left out until they catch up", flush=True)
    held, counted_anyway, unexplained = r["held"], r["counted_anyway"], r["unexplained"]
    newest_held = [g for g in held if g["game_date"] == r["newest_night"]]

    for g in held:
        print(f"[INFO] Game {g['game_id']} ({g['game_date']}, {' v '.join(g['teams'])}): no tracking data for "
              f"{', '.join(g['missing_for'])} yet; left out until NBA.com posts it")
    for g in counted_anyway:
        print(f"[WARN] Game {g['game_id']} ({g['game_date']}, {' v '.join(g['teams'])}): still no tracking data "
              f"after {MAX_HOLD_DAYS} days; counted without it")
    for t, n in unexplained.items():
        print(f"[INFO] {t}: passing data short {n} games we didn't find in the past {LOOKBACK_DAYS} days; counted as they are")

    out = {"checked_at_utc": datetime.now(timezone.utc).isoformat(), "season": season,
           "season_type": season_type, "games": held, "teams_short_not_found": unexplained}
    with open(out_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    os.replace(out_path + ".tmp", out_path)

    report = {
        "generated_at_utc": out["checked_at_utc"], "season": season, "season_type": season_type, "ok": True,
        "newest_night": r["newest_night"], "newest_night_games_left_out": len(newest_held),
        "teams_short_in_passing": r["short"], "dates_checked": sorted(r["dates_checked"]),
        "games_left_out": held, "games_counted_without_tracking": counted_anyway,
        "teams_short_not_found": unexplained, "output": out_path.replace("\\", "/"),
    }
    with open(report_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    os.replace(report_path + ".tmp", report_path)
    print(f"[OK]   {season} {season_type}: {len(held)} games left out until NBA.com posts their tracking data"
          + (f" ({len(newest_held)} of the newest night, {r['newest_night']})" if r["newest_night"] else ""))
    if args.need_newest_night and newest_held:
        return NOT_YET
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
