"""
scripts/ingest/nba_shot_quality.py

Fetches NBA.com's expected field goal % (xFG) for every shot of a season, with the assister on
each made shot. Used by build_season.py to pad PPPA toward each passer's shot-quality estimate.

NBA.com has xFG from 2025-26 on. For earlier seasons the script prints a skip message and exits 0.

Sources, per game (two requests):
    https://stats.nba.com/stats/shotqualityshotlog?LeagueID=00&GameID={game_id}
        one row per field-goal attempt: shooter, xFG ("shotQuality"), made, 2pt/3pt, event number
    https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json
        joined on event number (= actionNumber): assister ID, shot descriptor (pullup, driving, ...)
Game list: leaguegamelog (one request).

Each game is cached under assets/data/raw/{season}/{season_type_slug}/shot_quality_games/{game_id}.csv,
so a daily run only fetches new games. NBA.com has no xFG for a few games; a game whose shot log
is still empty EMPTY_FINAL_DAYS after it was played is cached as empty and not requested again.
A game played less than EMPTY_FINAL_DAYS ago whose shot log is empty or answers with a server
error (5xx) isn't posted yet: it is skipped and requested again on the next run.

Output:
    assets/data/raw/{season}/{season_type_slug}/nba_shot_quality.parquet
        One row per shot. Columns: game_id, game_date, event_num, shooter_id, team_id, xfg, made,
        three, pbp_person_id, assist_id, action_type, sub_type, descriptor, qualifiers, shot_distance
    reports/nba_shot_quality.json
    reports/data_through.json
        Date of the latest game played, for the site's "through games played on" line. Written only
        for the current season and season type in config/buckets.json, so backfills don't change it.

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_shot_quality.py --season 2026-27 --season-type "Regular Season"
"""

import argparse
import io
import json
import os
import sys
import time
from datetime import date, datetime, timezone
from typing import Callable, TypeVar

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import requests
from nba_api.stats.endpoints import leaguegamelog
from nba_api.stats.library.http import STATS_HEADERS

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import XFG_FIRST_SEASON  # noqa: E402
from scripts.ingest.nba_tracking_posted import held_back_games  # noqa: E402

SHOT_LOG_URL = "https://stats.nba.com/stats/shotqualityshotlog?LeagueID=00&GameID={game_id}"
PBP_URL = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json"
CDN_HEADERS = {**{k: v for k, v in STATS_HEADERS.items() if k != "Host"}, "Origin": "https://www.nba.com"}
SLEEP = 0.7                 # seconds between stats.nba.com requests
EMPTY_FINAL_DAYS = 3        # after this many days an empty shot log is cached as empty
MIN_GAME_COVERAGE = 0.85    # share of played games (older than EMPTY_FINAL_DAYS) that must have xFG
MIN_SHOOTER_MATCH = 0.95    # share of shots whose play-by-play row names the same shooter
AST_SHARE_RANGE = (0.45, 0.80)  # assisted share of made shots
COLUMNS = ["game_id", "game_date", "event_num", "shooter_id", "team_id", "xfg", "made", "three",
           "pbp_person_id", "assist_id", "action_type", "sub_type", "descriptor", "qualifiers", "shot_distance"]

T = TypeVar("T")


class ShotQualityError(RuntimeError):
    pass


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def with_retries(fn: Callable[[], T], label: str, attempts: int = 4) -> T:
    last_err: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:
            last_err = e
            if i == attempts:
                break
            wait = 10 * i
            print(f"[WARN] {label} failed (attempt {i}/{attempts}): {e}")
            print(f"[WARN] Waiting {wait}s then retrying...")
            time.sleep(wait)
    assert last_err is not None
    raise last_err


def get_json(url: str, headers: dict, label: str, attempts: int = 4) -> dict:
    def _call() -> dict:
        r = requests.get(url, headers=headers, timeout=60)
        r.raise_for_status()
        return r.json()
    return with_retries(_call, label, attempts)


def is_server_error(e: Exception) -> bool:
    resp = getattr(e, "response", None)
    return isinstance(e, requests.HTTPError) and resp is not None and resp.status_code >= 500


def fetch_game_list(season: str, season_type: str) -> pd.DataFrame:
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="T", timeout=60).get_data_frames()[0]
    df = with_retries(_call, f"game list {season}")
    games = df[["GAME_ID", "GAME_DATE"]].drop_duplicates("GAME_ID").sort_values("GAME_ID")
    return games.rename(columns={"GAME_ID": "game_id", "GAME_DATE": "game_date"}).reset_index(drop=True)


def fetch_game(game_id: str, attempts: int = 4) -> pd.DataFrame:
    """Shot log joined to live play-by-play. Empty frame if NBA.com has no xFG for the game (yet)."""
    sl = get_json(SHOT_LOG_URL.format(game_id=game_id), STATS_HEADERS, f"shot log {game_id}", attempts)
    time.sleep(SLEEP)
    shots = sl.get("shots") or []
    if not shots:
        return pd.DataFrame(columns=COLUMNS)
    pbp = get_json(PBP_URL.format(game_id=game_id), CDN_HEADERS, f"play-by-play {game_id}")
    acts = {a["actionNumber"]: a for a in (pbp.get("game") or {}).get("actions", [])}
    rows = []
    for s in shots:
        a = acts.get(s["eventNum"], {})
        rows.append({
            "game_id": game_id, "game_date": s["gameDate"], "event_num": s["eventNum"],
            "shooter_id": s["playerId"], "team_id": s["teamId"], "xfg": s["shotQuality"],
            "made": s["success"], "three": s["eventType"] == "3pt",
            "pbp_person_id": a.get("personId"), "assist_id": a.get("assistPersonId"),
            "action_type": a.get("actionType"), "sub_type": a.get("subType"), "descriptor": a.get("descriptor"),
            "qualifiers": "|".join(a.get("qualifiers") or []), "shot_distance": a.get("shotDistance"),
        })
    return pd.DataFrame(rows, columns=COLUMNS)


def write_data_through(games: pd.DataFrame, season: str, season_type: str) -> None:
    """reports/data_through.json: latest game date, for the current season only."""
    with open(os.path.join(REPO_ROOT, "config", "buckets.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    if (season, season_type) != (cfg.get("current_season"), cfg.get("default_season_type")) or games.empty:
        return
    out = {"season": season, "season_type": season_type,
           "last_game_date": str(games["game_date"].max())[:10]}
    path = os.path.join(REPO_ROOT, "reports", "data_through.json")
    ensure_dir(os.path.dirname(path))
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    os.replace(tmp, path)
    print(f"[OK]   Data through games played on {out['last_game_date']}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2026-27"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    if season < XFG_FIRST_SEASON:
        print(f"[INFO] {season}: NBA.com has no xFG before {XFG_FIRST_SEASON}; skipping.")
        return 0

    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    game_dir = os.path.join(raw_dir, "shot_quality_games")
    out_path = os.path.join(raw_dir, "nba_shot_quality.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", "nba_shot_quality.json")
    ensure_dir(game_dir)

    games = fetch_game_list(season, season_type)
    print(f"[INFO] {season} {season_type}: {len(games)} games played")
    # Games NBA.com hasn't posted tracking data for yet are left out (nba_tracking_posted.py)
    held = held_back_games(raw_dir)
    if held:
        games = games[~games["game_id"].astype(str).str.zfill(10).isin(held)].reset_index(drop=True)
        print(f"[INFO] {len(held)} games left out until NBA.com posts their tracking data")
    write_data_through(games, season, season_type)
    today = date.today()
    fetched = pending = 0
    for g in games.itertuples():
        path = os.path.join(game_dir, f"{g.game_id}.csv")
        if os.path.exists(path):
            continue
        age = (today - date.fromisoformat(str(g.game_date)[:10])).days
        recent = age < EMPTY_FINAL_DAYS
        try:
            df = fetch_game(g.game_id, attempts=2 if recent else 4)
        except requests.HTTPError as e:
            if not (recent and is_server_error(e)):
                raise
            pending += 1   # NBA.com answers with a server error until it posts a new game's xFG
            print(f"[INFO] shot log {g.game_id} ({str(g.game_date)[:10]}) not posted yet; trying again on the next run")
            continue
        if df.empty and recent:
            pending += 1   # xFG may not be posted yet; try again on the next run
            continue
        tmp = path + ".tmp"
        df.to_csv(tmp, index=False)
        os.replace(tmp, path)
        fetched += 1
        if fetched % 25 == 0:
            print(f"[INFO] {fetched} new games fetched...", flush=True)

    frames = [pd.read_csv(os.path.join(game_dir, f"{gid}.csv"))
              for gid in games["game_id"] if os.path.exists(os.path.join(game_dir, f"{gid}.csv"))]
    shots = pd.concat([f for f in frames if not f.empty], ignore_index=True) if frames else pd.DataFrame(columns=COLUMNS)
    shots["game_id"] = shots["game_id"].astype(str).str.zfill(10)
    shots["assist_id"] = shots["assist_id"].astype("Int64")
    shots["pbp_person_id"] = shots["pbp_person_id"].astype("Int64")

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    ages = (pd.Timestamp(today) - pd.to_datetime(games["game_date"])).dt.days
    final_games = set(games.loc[ages >= EMPTY_FINAL_DAYS, "game_id"])
    covered = set(shots["game_id"].unique())
    coverage = len(final_games & covered) / len(final_games) if final_games else 1.0
    shooter_match = float((shots["pbp_person_id"] == shots["shooter_id"]).mean()) if len(shots) else 0.0
    makes = shots[shots["made"] == 1]
    ast_share = float(makes["assist_id"].notna().mean()) if len(makes) else 0.0
    if final_games and coverage < MIN_GAME_COVERAGE:
        problems.append(f"xFG for {coverage:.1%} of games played {EMPTY_FINAL_DAYS}+ days ago "
                        f"(< {MIN_GAME_COVERAGE:.0%}).")
    if len(shots) and shooter_match < MIN_SHOOTER_MATCH:
        problems.append(f"Play-by-play shooter matches shot log for {shooter_match:.1%} of shots "
                        f"(< {MIN_SHOOTER_MATCH:.0%}).")
    if len(makes) and not (AST_SHARE_RANGE[0] <= ast_share <= AST_SHARE_RANGE[1]):
        problems.append(f"Assisted share of makes {ast_share:.1%} outside {AST_SHARE_RANGE}.")

    report = {
        "generated_at_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "ok": not problems,
        "games_played": int(len(games)),
        "games_with_xfg": int(len(covered)),
        "games_pending": int(pending),
        "games_without_xfg": sorted(final_games - covered),
        "coverage_of_final_games": round(coverage, 4),
        "shots": int(len(shots)),
        "assisted_makes": int(makes["assist_id"].notna().sum()),
        "shooter_match_rate": round(shooter_match, 4),
        "league_xfg": round(float(shots["xfg"].mean()), 4) if len(shots) else None,
        "league_fg_pct": round(float(shots["made"].mean()), 4) if len(shots) else None,
        "problems": problems,
        "output": out_path.replace("\\", "/"),
    }
    ensure_dir(os.path.dirname(report_path))
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    if problems:
        raise ShotQualityError(f"{season}: " + " | ".join(problems))

    tmp = out_path + ".tmp"
    shots.to_parquet(tmp, index=False)
    os.replace(tmp, out_path)
    print(f"[OK]   {season}: {len(covered)} of {len(games)} games with xFG ({fetched} fetched this run, "
          f"{pending} not posted yet), {len(shots):,} shots, {report['assisted_makes']:,} assisted makes")
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
