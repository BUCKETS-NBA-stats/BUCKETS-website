import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from typing import Callable, TypeVar

import pandas as pd
from nba_api.stats.endpoints import (boxscoretraditionalv3, leaguedashplayerstats, leaguedashptstats,
                                     leaguegamelog, playergamelogs)

# --- Make repo root importable so we can import scripts/ingest/nba_policy.py ---
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_policy import validate_player_totals_df  # noqa: E402
from scripts.ingest.nba_tracking_posted import held_back_games  # noqa: E402

T = TypeVar("T")

# NBA.com's passing tracking (potential assists and the rest) starts in 2013-14; earlier seasons get
# box-score totals only
TRACKING_FIRST_SEASON = "2013-14"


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


def fetch_traditional_totals(season: str, season_type: str) -> pd.DataFrame:
    def _call() -> pd.DataFrame:
        resp = leaguedashplayerstats.LeagueDashPlayerStats(
            season=season,
            season_type_all_star=season_type,
            per_mode_detailed="Totals",
        )
        return resp.get_data_frames()[0]

    df = with_retries(_call, "NBA traditional totals", attempts=5)
    validate_player_totals_df(df, "nba_traditional_totals", min_rows=150)
    pgl, lgl, tgl = fetch_game_logs(season, season_type)
    held = held_back_games(raw_dir_for(season, season_type))
    df = take_out_held_back(df, pgl, held)
    return fix_wrong_game_logs(df, pgl[~pgl["GAME_ID"].isin(held)], lgl[~lgl["GAME_ID"].isin(held)], tgl)


def raw_dir_for(season: str, season_type: str) -> str:
    slug = "regular" if season_type == "Regular Season" else "playoffs"
    return os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)


def fetch_game_logs(season: str, season_type: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """NBA.com's player game logs (playergamelogs: what its season totals add up), its league game log
    for players and for teams (leaguegamelog). GAME_ID as ten digits."""
    def _player_logs() -> pd.DataFrame:
        return playergamelogs.PlayerGameLogs(season_nullable=season, season_type_nullable=season_type,
                                             timeout=60).get_data_frames()[0]

    def _league_log(level: str) -> Callable[[], pd.DataFrame]:
        return lambda: leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                                   player_or_team_abbreviation=level,
                                                   timeout=60).get_data_frames()[0]

    pgl = with_retries(_player_logs, "NBA player game logs", attempts=5)
    time.sleep(1)
    lgl = with_retries(_league_log("P"), "NBA league game log (players)", attempts=5)
    time.sleep(1)
    tgl = with_retries(_league_log("T"), "NBA league game log (teams)", attempts=5)
    for g in (pgl, lgl, tgl):
        if "GAME_ID" in g.columns:
            g["GAME_ID"] = g["GAME_ID"].astype(str).str.zfill(10)
    return pgl, lgl, tgl


# Season-total columns that add up game by game
SUM_STATS = ["MIN", "FGM", "FGA", "FG3M", "FG3A", "FTM", "FTA", "OREB", "DREB", "REB", "AST", "TOV", "STL",
             "BLK", "BLKA", "PF", "PFD", "PTS", "PLUS_MINUS", "NBA_FANTASY_PTS", "DD2", "TD3", "WNBA_FANTASY_PTS"]


def take_out_held_back(df: pd.DataFrame, pgl: pd.DataFrame, held: set[str]) -> pd.DataFrame:
    """Season totals without the games NBA.com hasn't posted tracking data for yet
    (nba_tracking_posted.py): each player's rows for those games in the player game logs, which his
    totals add up, come off his totals. A player with no other game is left out."""
    if not held or pgl.empty:
        return df
    out = pgl[pgl["GAME_ID"].isin(held)]
    if out.empty:
        return df
    df = df.copy()
    sums = out.groupby("PLAYER_ID")[[c for c in SUM_STATS if c in out.columns]].sum()
    wl = out.groupby("PLAYER_ID")["WL"].agg(W=lambda s: int((s == "W").sum()), L=lambda s: int((s == "L").sum()))
    gp = out.groupby("PLAYER_ID")["GAME_ID"].nunique()
    row = df["PLAYER_ID"].isin(gp.index)
    pid = df.loc[row, "PLAYER_ID"]
    for c in sums.columns:
        if c in df.columns:
            df.loc[row, c] = df.loc[row, c] - pid.map(sums[c]).values
    df.loc[row, "GP"] = df.loc[row, "GP"] - pid.map(gp).values
    for c in ("W", "L"):
        if c in df.columns:
            df.loc[row, c] = df.loc[row, c] - pid.map(wl[c]).values
    if "W_PCT" in df.columns:
        n = df.loc[row, "W"] + df.loc[row, "L"]
        df.loc[row, "W_PCT"] = (df.loc[row, "W"] / n.where(n > 0)).round(3).fillna(0.0)
    for made, att, pct in [("FGM", "FGA", "FG_PCT"), ("FG3M", "FG3A", "FG3_PCT"), ("FTM", "FTA", "FT_PCT")]:
        if pct in df.columns:
            a = df.loc[row, att]
            df.loc[row, pct] = (df.loc[row, made] / a.where(a > 0)).round(3).fillna(0.0)
    gone = df["GP"] <= 0
    df = df[~gone].reset_index(drop=True)
    print(f"[INFO] Season totals: {len(held)} games left out until NBA.com posts their tracking data "
          f"({int(row.sum())} players; {int(gone.sum())} with no other game)")
    return df


# Counting stats in the season totals that a wrong game can throw off
GAME_STATS = ["FGM", "FGA", "FG3M", "FG3A", "FTM", "FTA", "OREB", "DREB", "REB", "AST", "STL", "BLK",
              "TOV", "PF", "PTS"]
BOX_NAMES = {"FGM": "fieldGoalsMade", "FGA": "fieldGoalsAttempted", "FG3M": "threePointersMade",
             "FG3A": "threePointersAttempted", "FTM": "freeThrowsMade", "FTA": "freeThrowsAttempted",
             "OREB": "reboundsOffensive", "DREB": "reboundsDefensive", "REB": "reboundsTotal",
             "AST": "assists", "STL": "steals", "BLK": "blocks", "TOV": "turnovers", "PF": "foulsPersonal",
             "PTS": "points", "PLUS_MINUS": "plusMinusPoints"}


def box_minutes(m) -> float:
    """Box score minutes as NBA.com writes them ("38:60" is 38 minutes and 60 seconds)."""
    if not isinstance(m, str) or ":" not in m:
        return 0.0
    mm, ss = m.split(":")
    return int(mm) + float(ss) / 60


def fix_wrong_game_logs(df: pd.DataFrame, pgl: pd.DataFrame, lgl: pd.DataFrame,
                        tgl: pd.DataFrame) -> pd.DataFrame:
    """NBA.com's season totals add up its player game logs (playergamelogs). Now and then a game's
    rows there stay wrong for days, short of what the player did (MIL-MIN on Dec 23, 2026: Bones
    Hyland 9 FGA and 8 points against 14 and 16 in the game). The league game log (leaguegamelog)
    and the game's box score have the game right, and add up to the final score.

    Each run compares the two game logs game by game. For a game where they differ, we take the
    players' numbers from the game's box score (checked against the league game log and the final
    score) and correct their season totals by the difference. Nothing is saved: once NBA.com fixes
    its game logs, the two agree, no game is corrected and the totals are NBA.com's own again."""
    if pgl.empty or lgl.empty:
        return df

    key = ["PLAYER_ID", "GAME_ID"]
    m = pgl[key + GAME_STATS + ["MIN"]].merge(lgl[key + GAME_STATS + ["MIN"]], on=key, how="outer",
                                               suffixes=("", "_lg"))
    m = m.fillna(0)
    differs = (m[GAME_STATS].values != m[[c + "_lg" for c in GAME_STATS]].values).any(axis=1) \
        | ((m["MIN"] - m["MIN_lg"]).abs() > 1)
    games = sorted(m.loc[differs, "GAME_ID"].unique())
    if not games:
        return df
    if len(games) > 10:
        raise RuntimeError(f"NBA.com's two player game logs differ in {len(games)} games; "
                           "too many to correct from box scores")

    df = df.copy()
    final = tgl.set_index(["GAME_ID", "TEAM_ID"])["PTS"]
    # A player's totals are corrected only while they still add up his game logs, so a fix NBA.com
    # makes to its totals first is never corrected a second time
    log_sums = pgl.groupby("PLAYER_ID")[GAME_STATS].sum()
    totals = df.set_index("PLAYER_ID")[GAME_STATS]
    for gid in games:
        def _box(gid=gid) -> pd.DataFrame:
            return boxscoretraditionalv3.BoxScoreTraditionalV3(game_id=gid, timeout=60).get_data_frames()[0]

        box = with_retries(_box, f"NBA box score {gid}", attempts=5).rename(columns={"personId": "PLAYER_ID"})
        time.sleep(1)
        for team_id, pts in box.groupby("teamId")["points"].sum().items():
            if final.get((gid, team_id)) != pts:
                raise RuntimeError(f"Box score {gid}: team {team_id} players add up to {pts} points, "
                                   f"final score says {final.get((gid, team_id))}")
        box = box.set_index("PLAYER_ID")
        lg = lgl[lgl["GAME_ID"] == gid].set_index("PLAYER_ID")
        pg = pgl[pgl["GAME_ID"] == gid].set_index("PLAYER_ID")
        fixed = []
        for pid in box.index:
            b = box.loc[pid]
            b_stats = {c: float(b[BOX_NAMES[c]]) for c in GAME_STATS}
            if pid in lg.index and any(b_stats[c] != lg.at[pid, c] for c in GAME_STATS):
                raise RuntimeError(f"Box score {gid}: player {pid} differs from the league game log")
            if pid not in pg.index:
                continue
            delta = {c: b_stats[c] - float(pg.at[pid, c]) for c in GAME_STATS}
            delta["MIN"] = box_minutes(b["minutes"]) - float(pg.at[pid, "MIN"])
            delta["PLUS_MINUS"] = float(b["plusMinusPoints"]) - float(pg.at[pid, "PLUS_MINUS"])
            if all(abs(v) < 0.02 for v in delta.values()):
                continue
            name = f"{b['firstName']} {b['familyName']}"
            if pid not in totals.index or not (totals.loc[pid] == log_sums.loc[pid]).all():
                print(f"[WARN] Game {gid}: {name}'s season totals no longer add up his game logs; left as reported")
                continue
            row = df["PLAYER_ID"] == pid
            for c, v in delta.items():
                if c in df.columns:
                    df.loc[row, c] = df.loc[row, c] + (v if c == "MIN" else int(round(v)))
            for made, att, pct in [("FGM", "FGA", "FG_PCT"), ("FG3M", "FG3A", "FG3_PCT"), ("FTM", "FTA", "FT_PCT")]:
                if pct in df.columns:
                    a = df.loc[row, att]
                    df.loc[row, pct] = (df.loc[row, made] / a.where(a > 0)).round(3).fillna(0.0)
            changed = ", ".join(f"{v:+.1f} {c}" if c == "MIN" else f"{int(round(v)):+d} {c}"
                                for c, v in delta.items() if abs(v) >= 0.05)
            fixed.append(f"{name} ({changed})")
        date = lg["GAME_DATE"].iloc[0][:10] if len(lg) else "?"
        print(f"[WARN] Game {gid} ({date}): NBA.com's player game logs are wrong; season totals corrected "
              f"from the box score for {len(fixed)} players: {'; '.join(fixed)}")
    return df


def fetch_passing_totals(season: str, season_type: str) -> pd.DataFrame:
    def _call() -> pd.DataFrame:
        resp = leaguedashptstats.LeagueDashPtStats(
            season=season,
            season_type_all_star=season_type,
            per_mode_simple="Totals",
            pt_measure_type="Passing",
            player_or_team="Player",
        )
        return resp.get_data_frames()[0]

    df = with_retries(_call, "NBA passing totals", attempts=5)
    validate_player_totals_df(df, "nba_passing_totals", min_rows=150)
    return fix_bad_potential_assists(df, season, season_type)


CORRECTIONS_CSV = os.path.join(REPO_ROOT, "config", "potential_ast_corrections.csv")


def fix_bad_potential_assists(df: pd.DataFrame, season: str, season_type: str) -> pd.DataFrame:
    """NBA.com has revised a few games' potential assists to impossible values (e.g. Scheierman 517
    on 4 assists, BOS-MIA on April 1, 2026). config/potential_ast_corrections.csv holds each
    affected player's value as NBA.com first published it, recovered from the daily staging
    snapshots in git. For each listed game we fetch the game as NBA.com reports it now and, where
    it still shows the bad value, swap the original back into the season total."""
    if not os.path.exists(CORRECTIONS_CSV):
        return df
    fixes = pd.read_csv(CORRECTIONS_CSV)
    fixes = fixes[(fixes["season"] == season) & (fixes["season_type"] == season_type)]
    df = df.copy()
    for date, rows in fixes.groupby("game_date"):
        d = datetime.strptime(date, "%Y-%m-%d").strftime("%m/%d/%Y")

        def _call(d=d) -> pd.DataFrame:
            return leaguedashptstats.LeagueDashPtStats(
                season=season, season_type_all_star=season_type, per_mode_simple="Totals",
                pt_measure_type="Passing", player_or_team="Player",
                date_from_nullable=d, date_to_nullable=d,
            ).get_data_frames()[0]

        game = with_retries(_call, f"NBA passing {date}", attempts=5).set_index("PLAYER_ID")["POTENTIAL_AST"]
        fixed = 0
        for r in rows.itertuples():
            now = game.get(r.player_id)
            if now != r.potential_ast_reported:
                print(f"[WARN] Passing {date}: {r.player_name} potential assists now {now}, "
                      f"expected {r.potential_ast_reported}; left as reported")
                continue
            df.loc[df["PLAYER_ID"] == r.player_id, "POTENTIAL_AST"] += r.potential_ast_original - now
            fixed += 1
        print(f"[INFO] Passing {date}: restored originally published potential assists for {fixed} players")
    return df


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2025-26"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season = args.season
    season_type = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"

    out_dir = os.path.join("assets", "data", "raw", season, season_type_slug)
    ensure_dir(out_dir)
    ensure_dir("reports")

    sources = [
        {
            "id": "nba_traditional_totals",
            "filename": "nba_traditional_totals.parquet",
            "fetch": lambda: fetch_traditional_totals(season, season_type),
        },
        {
            "id": "nba_passing_totals",
            "filename": "nba_passing_totals.parquet",
            "fetch": lambda: fetch_passing_totals(season, season_type),
        },
    ]
    if season < TRACKING_FIRST_SEASON:
        sources = [s for s in sources if s["id"] != "nba_passing_totals"]

    manifest_files = []

    for src in sources:
        fid = src["id"]
        fpath = os.path.join(out_dir, src["filename"])
        df = src["fetch"]()
        atomic_write_parquet(df, fpath)
        manifest_files.append(
            {
                "id": fid,
                "path": fpath.replace("\\", "/"),
                "rows": int(df.shape[0]),
                "cols": int(df.shape[1]),
                "ok": True,
                "error": None,
            }
        )
        print(f"[OK] Wrote {fid}: {fpath} ({df.shape[0]} rows, {df.shape[1]} cols)")

    manifest = {
        "generated_at_utc": utc_now_iso(),
        "season": season,
        "season_type": season_type,
        "raw_dir": out_dir.replace("\\", "/"),
        "raw_files": manifest_files,
        "ok": True,
        "policy": {"level": "player", "mode": "totals", "filters": "none"},
    }

    with open(os.path.join("reports", "ingest_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
