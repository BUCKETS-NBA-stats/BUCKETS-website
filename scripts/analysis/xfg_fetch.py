"""
scripts/analysis/xfg_fetch.py

Fetches what the xFG padding test (scripts/analysis/xfg_prior_test.py) needs for one season:
  - NBA.com shot log with xFG per shot, one request per game (stats.nba.com shotqualityshotlog)
  - NBA.com live play-by-play per game, for the assister's player ID and the shot descriptor
    (cdn.nba.com liveData playbyplay)
  - NBA.com passing tracking totals for each game date (leaguedashptstats, Passing, one date at a time)

Resumable: each game and date is cached under scripts/analysis/credit_curve_cache/xfg/{season}/ and
skipped on the next run. Analysis only; not part of the daily pipeline.
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd
import requests
from nba_api.stats.endpoints import leaguedashptstats
from nba_api.stats.library.http import STATS_HEADERS

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
CACHE = os.path.join(REPO_ROOT, "scripts", "analysis", "credit_curve_cache", "xfg")
CDN_HEADERS = {**{k: v for k, v in STATS_HEADERS.items() if k != "Host"}, "Origin": "https://www.nba.com"}
SLEEP = 0.7


def get_json(url: str, headers: dict, label: str) -> dict | None:
    for i in range(4):
        try:
            r = requests.get(url, headers=headers, timeout=60)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()
        except Exception as e:  # noqa: BLE001
            print(f"[WARN] {label}: {e} (attempt {i + 1})")
            time.sleep(5 * (i + 1))
    raise RuntimeError(f"failed after retries: {label}")


def fetch_game(game_id: str, out_dir: str) -> str:
    path = os.path.join(out_dir, "games", f"{game_id}.csv")
    if os.path.exists(path):
        return "cached"
    sl = get_json(f"https://stats.nba.com/stats/shotqualityshotlog?LeagueID=00&GameID={game_id}", STATS_HEADERS,
                  f"shot log {game_id}")
    time.sleep(SLEEP)
    shots = (sl or {}).get("shots") or []
    if not shots:
        return "no shots"
    pbp = get_json(f"https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{game_id}.json", CDN_HEADERS,
                   f"play-by-play {game_id}")
    acts = {a["actionNumber"]: a for a in ((pbp or {}).get("game") or {}).get("actions", [])}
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
    tmp = path + ".tmp"
    pd.DataFrame(rows).to_csv(tmp, index=False)
    os.replace(tmp, path)
    return f"{len(rows)} shots"


def fetch_date(date: str, season: str, out_dir: str) -> str:
    path = os.path.join(out_dir, "passing", f"{date}.csv")
    if os.path.exists(path):
        return "cached"
    mdy = datetime.strptime(date, "%Y-%m-%d").strftime("%m/%d/%Y")
    for i in range(4):
        try:
            df = leaguedashptstats.LeagueDashPtStats(
                season=season, season_type_all_star="Regular Season", per_mode_simple="Totals",
                pt_measure_type="Passing", player_or_team="Player", date_from_nullable=mdy, date_to_nullable=mdy,
                timeout=60,
            ).get_data_frames()[0]
            break
        except Exception as e:  # noqa: BLE001
            print(f"[WARN] passing {date}: {e} (attempt {i + 1})")
            time.sleep(5 * (i + 1))
    else:
        raise RuntimeError(f"failed after retries: passing {date}")
    time.sleep(SLEEP)
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False)
    os.replace(tmp, path)
    return f"{len(df)} players"


def main() -> int:
    ap = argparse.ArgumentParser(description="Fetch per-shot xFG, assisters and daily passing totals for one season.")
    ap.add_argument("--season", default="2025-26")
    ap.add_argument("--max-games", type=int, default=1230)
    args = ap.parse_args()
    yy = args.season[2:4]
    out_dir = os.path.join(CACHE, args.season)
    os.makedirs(os.path.join(out_dir, "games"), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "passing"), exist_ok=True)

    misses = 0
    for n in range(1, args.max_games + 1):
        gid = f"002{yy}{n:05d}"
        status = fetch_game(gid, out_dir)
        if status == "no shots":
            misses += 1
            if misses >= 40:
                print(f"[INFO] 40 games in a row with no shots; stopping at {gid}")
                break
        else:
            misses = 0
        if n % 25 == 0 or status == "no shots":
            print(f"[INFO] {gid}: {status}", flush=True)

    files = [os.path.join(out_dir, "games", f) for f in os.listdir(os.path.join(out_dir, "games")) if f.endswith(".csv")]
    dates = sorted({d for f in files for d in pd.read_csv(f, usecols=["game_date"])["game_date"].unique()})
    print(f"[INFO] {len(files)} games, {len(dates)} dates")
    for d in dates:
        print(f"[INFO] passing {d}: {fetch_date(d, args.season, out_dir)}", flush=True)
    print("[OK]   Fetch complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
