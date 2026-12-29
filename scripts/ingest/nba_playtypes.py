import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from typing import Callable, TypeVar

import pandas as pd
from nba_api.stats.endpoints import leaguegamelog, synergyplaytypes

# --- Make repo root importable so we can import scripts/ingest/nba_policy.py ---
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_policy import validate_playtypes_df  # noqa: E402

T = TypeVar("T")

PLAY_TYPES = [
    "Isolation",
    "PRBallHandler",
    "PRRollman",
    "Postup",
    "Spotup",
    "Handoff",
    "Cut",
    "OffScreen",
    "OffRebound",
    "Misc",
    "Transition",
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def atomic_write_parquet(df: pd.DataFrame, out_path: str) -> None:
    tmp_path = out_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, out_path)


def with_retries(fn: Callable[[], T], label: str, attempts: int = 5) -> T:
    last_err: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:
            last_err = e
            if i == attempts:
                break
            wait = 2 ** i
            print(f"[WARN] {label} failed (attempt {i}/{attempts}): {e}")
            print(f"[WARN] Waiting {wait}s then retrying...")
            time.sleep(wait)
    assert last_err is not None
    raise last_err


def fetch_play_type(season: str, season_type: str, play_type: str, level: str = "P") -> pd.DataFrame:
    """level "P" = one row per player per team, "T" = team totals."""
    def _call() -> pd.DataFrame:
        resp = synergyplaytypes.SynergyPlayTypes(
            season=season,
            season_type_all_star=season_type,
            play_type_nullable=play_type,
            type_grouping_nullable="offensive",
            player_or_team_abbreviation=level,
            per_mode_simple="Totals",
        )
        return resp.get_data_frames()[0]

    label = "team " if level == "T" else ""
    df = with_retries(_call, f"NBA {label}play type [{play_type}]", attempts=5)
    df["PLAY_TYPE"] = play_type
    return df


BOX_COLS = ["FGA", "FGM", "FG3M", "FTA", "FTM", "TOV", "PTS"]


def fetch_player_team_games(season: str, season_type: str) -> pd.DataFrame:
    """Games (GP), minutes (MIN) and box score (BOX_COLS) each player had with each team, the date of
    his first game there, the team's games (TEAM_GP) and its games left out until NBA.com posts their
    tracking data (TEAM_HELD_BACK). Staging uses these with the team totals to
    fill games missing from NBA.com's play-type data and the plays NBA.com doesn't list for a player
    (docs/filling_every_cell_plan.md, 1a): his box score with a team minus his listed rows there."""
    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(
            season=season, season_type_all_star=season_type, player_or_team_abbreviation="P",
        ).get_data_frames()[0]

    log = with_retries(_call, "NBA player game log", attempts=5)
    # Games NBA.com hasn't posted tracking data for yet are left out (nba_tracking_posted.py);
    # TEAM_HELD_BACK counts them, as the team's play-type data may already hold them
    from scripts.ingest.nba_tracking_posted import held_back_games
    slug = "regular" if season_type == "Regular Season" else "playoffs"
    held = held_back_games(os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug))
    gid = log["GAME_ID"].astype(str).str.zfill(10)
    team_held = log[gid.isin(held)].groupby("TEAM_ID")["GAME_ID"].nunique()
    log = log[~gid.isin(held)]
    out = (log.groupby(["PLAYER_ID", "TEAM_ID", "TEAM_ABBREVIATION"], as_index=False)
              .agg(GP=("GAME_ID", "nunique"), MIN=("MIN", "sum"), FIRST_GAME_DATE=("GAME_DATE", "min"),
                   **{c: (c, "sum") for c in BOX_COLS}))
    out["TEAM_GP"] = out["TEAM_ID"].map(log.groupby("TEAM_ID")["GAME_ID"].nunique())
    out["TEAM_HELD_BACK"] = out["TEAM_ID"].map(team_held).fillna(0).astype("int64")
    return out


ROW_KEY = ["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]


def update_last_seen(df_today: pd.DataFrame, path: str, today: str) -> pd.DataFrame:
    """
    Every play-type row NBA.com has listed this season, as last listed. NBA.com sometimes lists a
    player's play type one day and drops it later (Russell Westbrook's spot-up and transition rows,
    April 2026); staging keeps the last listed numbers for a row missing today
    (docs/filling_every_cell_plan.md, 1b). Columns: today's columns plus LAST_SEEN (date).
    """
    cur = df_today.assign(LAST_SEEN=today)
    if os.path.exists(path):
        prev = pd.read_parquet(path)
        have = set(map(tuple, cur[ROW_KEY].to_numpy()))
        gone = prev[[tuple(k) not in have for k in prev[ROW_KEY].to_numpy()]]
        cur = pd.concat([cur, gone], ignore_index=True)
    atomic_write_parquet(cur, path)
    return cur


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2025-26"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    parser.add_argument("--games-only", action="store_true",
                        help="refresh only nba_player_team_games.parquet (one request)")
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"

    out_dir = os.path.join("assets", "data", "raw", season, season_type_slug)
    ensure_dir(out_dir)
    ensure_dir("reports")

    if args.games_only:
        df_games = fetch_player_team_games(season, season_type)
        games_path = os.path.join(out_dir, "nba_player_team_games.parquet")
        atomic_write_parquet(df_games, games_path)
        print(f"[OK] Wrote nba_player_team_games: {games_path} ({df_games.shape[0]} rows)")
        return 0

    frames = []
    for play_type in PLAY_TYPES:
        df = fetch_play_type(season, season_type, play_type)
        frames.append(df)
        print(f"[OK] Fetched play type [{play_type}]: {df.shape[0]} rows")

    df_all = pd.concat(frames, ignore_index=True)
    # Playoffs from 2023-24 on list only players with 10+ plays: about 500 rows
    validate_playtypes_df(df_all, "nba_playtypes", min_rows=500 if season_type == "Regular Season" else 300)

    out_path = os.path.join(out_dir, "nba_playtypes.parquet")
    atomic_write_parquet(df_all, out_path)
    print(f"[OK] Wrote nba_playtypes: {out_path} ({df_all.shape[0]} rows, {df_all.shape[1]} cols)")
    seen_path = os.path.join(out_dir, "nba_playtypes_last_seen.parquet")
    seen = update_last_seen(df_all, seen_path, datetime.now(timezone.utc).date().isoformat())
    print(f"[OK] Wrote nba_playtypes_last_seen: {seen_path} ({len(seen) - len(df_all)} rows not listed today)")

    df_team = pd.concat([fetch_play_type(season, season_type, pt, level="T") for pt in PLAY_TYPES],
                        ignore_index=True)
    team_path = os.path.join(out_dir, "nba_playtypes_team.parquet")
    atomic_write_parquet(df_team, team_path)
    print(f"[OK] Wrote nba_playtypes_team: {team_path} ({df_team.shape[0]} rows)")

    df_games = fetch_player_team_games(season, season_type)
    games_path = os.path.join(out_dir, "nba_player_team_games.parquet")
    atomic_write_parquet(df_games, games_path)
    print(f"[OK] Wrote nba_player_team_games: {games_path} ({df_games.shape[0]} rows)")

    manifest = {
        "generated_at_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "raw_dir": out_dir.replace("\\", "/"),
        "raw_files": [
            {
                "id": "nba_playtypes",
                "path": out_path.replace("\\", "/"),
                "rows": int(df_all.shape[0]),
                "cols": int(df_all.shape[1]),
                "ok": True,
                "error": None,
            },
            {"id": "nba_playtypes_team", "path": team_path.replace("\\", "/"),
             "rows": int(df_team.shape[0]), "cols": int(df_team.shape[1]), "ok": True, "error": None},
            {"id": "nba_player_team_games", "path": games_path.replace("\\", "/"),
             "rows": int(df_games.shape[0]), "cols": int(df_games.shape[1]), "ok": True, "error": None},
        ],
        "ok": True,
        "play_types_fetched": PLAY_TYPES,
        "policy": {"level": "player", "type_grouping": "offensive", "mode": "Totals"},
    }

    with open(os.path.join("reports", "playtypes_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
