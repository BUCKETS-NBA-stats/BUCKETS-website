"""
scripts/ingest/nba_pbp_possessions.py

Splits every saved game's play-by-play into possessions, tracks who was on the floor, and writes each
player's offensive possessions and turnovers for the season. Needs no new play-by-play downloads: it
reads the games scripts/ingest/nba_pbp_shots.py saved under
assets/data/raw/{season}/{season_type_slug}/pbp_games/{game_id}.csv (run that first).

Who is on the floor
    Each period's starters are the players who show up (an action, an assist or being subbed out) before
    being subbed in; a team short of five takes players from the end of the previous period. The live
    feed (2019-20 on) names both players in a substitution by ID. playbyplayv3, and some 2019-20
    live-feed files, give only the player going out by ID, so the player coming in is matched by name
    to a player his team used in the game (player game log, one request), then by how the game's own
    text names him, then as the one player his team used who shows up nowhere else by ID. Teammates
    who share the name in the text (the Lopez twins as "Lopez") are told apart by who is on the floor.

When a possession ends
    A made shot (not an and-one), the last free throw of a trip made (technical, flagrant, away-from-play,
    clear-path and take free throws don't count), a defensive rebound after a missed shot or missed last
    free throw, a turnover, or the end of a period when the team with the ball had done something, had a
    miss waiting for a rebound, or had held it for 12 seconds or more. 2025-26 on, NBA.com logs
    end-of-quarter heaves as a team event; they count as shots. A possession that ends on free
    throws (or on the rebound of a missed last free throw) goes to the five players on the floor when
    the foul was called, so players subbed in before the free throws don't get it.

Turnovers
    Every turnover NBA.com puts on a player ("no turnover" rows left out). Bad passes: live feed "bad pass"
    and out-of-bounds turnovers described as a bad pass; playbyplayv3 "Bad Pass", "Out of Bounds - Bad
    Pass Turnover", and "Lost Ball" turnovers with a steal logged at the same moment.

Reading each game and splitting it into possessions is scripts/ingest/pbp_events.py (split_game), the
one reader for every number we take from the play-by-play; this script adds up its counts per player.

Checks (collect, report, then raise once): every saved game splits into two teams; each player's minutes
on the floor in each game against the box score; turnovers against the box score; substitutes matched;
possessions per 48 minutes in a normal range.

Output:
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_possessions.parquet
        One row per player. PLAYER_ID, OffPoss, DefPoss, Turnovers, BadPassTurnovers,
        BadPassOutOfBoundsTurnovers, Minutes (on the floor, from the play-by-play), BoxMinutes.
    assets/data/raw/{season}/{season_type_slug}/nba_pbp_possession_log.parquet
        One row per possession: game_id, period, team_id (offence), opp_id, start_s and end_s (seconds
        left in the period), end_how (made_fg, ft, def_reb, turnover, period_end), off1..off5, def1..def5.
    assets/data/raw/{season}/{season_type_slug}/nba_player_game_log.parquet
        The player game log the checks and name matching use (saved; refetched each run).
    reports/nba_pbp_possessions_{season}_{season_type_slug}.json

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_pbp_possessions.py --season 2016-17 --season-type "Regular Season"
"""

import argparse
import glob
import json
import os
import sys
import time
from datetime import datetime, timezone

import pandas as pd
from nba_api.stats.endpoints import leaguegamelog

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

# (importing nba_pbp_shots also sets stdout to UTF-8)
from scripts.ingest.nba_pbp_shots import with_retries  # noqa: E402
# reading a game and splitting it into possessions: scripts/ingest/pbp_events.py
from scripts.ingest.pbp_events import LINEUP_COLS, LOG_COLS, split_game  # noqa: E402

MIN_GAMES_SPLIT = 0.995         # share of saved games that must split into two teams
MINUTES_TOLERANCE = 3.0         # minutes a player's floor time in a game may differ from the box score (a wrong
                                # five at a period start shows up as a quarter; 2005-06 and 2006-07 have small
                                # gaps up to 2.5 minutes in 4-6% of player-games, every later season in 0-0.2%)
MIN_MINUTES_CLOSE = 0.99        # share of player-games within that tolerance
BOX_MINUTES_SLACK = 5.0         # a game whose box-score minutes are further than this from its length is left out
MAX_MINUTES_TOTAL_GAP = 0.005   # season floor minutes vs box-score minutes
MIN_TOV_CLOSE = 0.98            # share of players whose turnovers are within 1 of the box score
MAX_SUB_UNMATCHED = 0.002       # share of substitutions whose incoming player isn't identified
POSS_PER_48_RANGE = (80.0, 120.0)


class PbpPossessionsError(RuntimeError):
    pass


def load_game_log(season: str, season_type: str, raw_dir: str) -> pd.DataFrame:
    """Player game log (one request), saved; the saved copy is used if NBA.com doesn't answer."""
    path = os.path.join(raw_dir, "nba_player_game_log.parquet")

    def _call() -> pd.DataFrame:
        return leaguegamelog.LeagueGameLog(season=season, season_type_all_star=season_type,
                                           player_or_team_abbreviation="P", timeout=60).get_data_frames()[0]
    try:
        log = with_retries(_call, f"player game log {season}", attempts=3)
    except Exception as e:
        if not os.path.exists(path):
            raise
        print(f"[WARN] Player game log not fetched ({e}); using the saved one", flush=True)
        return pd.read_parquet(path)
    log = log[["GAME_ID", "TEAM_ID", "PLAYER_ID", "PLAYER_NAME", "MIN", "TOV"]].copy()
    log["GAME_ID"] = log["GAME_ID"].astype(str).str.zfill(10)
    log.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)
    return log


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2016-17"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season, season_type = args.season, args.season_type
    slug = "regular" if season_type == "Regular Season" else "playoffs"
    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)
    game_dir = os.path.join(raw_dir, "pbp_games")
    games_path = os.path.join(raw_dir, "nba_games.parquet")
    out_path = os.path.join(raw_dir, "nba_pbp_possessions.parquet")
    log_path = os.path.join(raw_dir, "nba_pbp_possession_log.parquet")
    report_path = os.path.join(REPO_ROOT, "reports", f"nba_pbp_possessions_{season}_{slug}.json")
    if not os.path.exists(games_path):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {games_path}. Run nba_pbp_shots.py first.")

    t0 = time.time()
    games = pd.read_parquet(games_path)
    files = {os.path.basename(f)[:-4].zfill(10): f for f in glob.glob(os.path.join(game_dir, "*.csv"))}
    have = [g for g in games["game_id"].astype(str).str.zfill(10) if g in files]
    gl = load_game_log(season, season_type, raw_dir)
    roster: dict[str, dict[int, list[tuple[int, str]]]] = {}
    for r in gl[["GAME_ID", "TEAM_ID", "PLAYER_ID", "PLAYER_NAME"]].itertuples(index=False):
        roster.setdefault(r.GAME_ID, {}).setdefault(int(r.TEAM_ID), []).append((int(r.PLAYER_ID), r.PLAYER_NAME))
    print(f"[INFO] {season} {season_type}: {len(have)} of {len(games)} games saved; splitting into possessions", flush=True)

    stats = {k: 0 for k in ["games_not_split", "subs", "subs_unmatched", "short_lineups", "short_after_carry", "long_lineups"]}
    tot: dict[str, dict[int, float]] = {k: {} for k in ["off", "def", "tov", "bp", "oob"]}
    game_min: list[tuple[str, int, float]] = []
    log: list[tuple] = []
    periods: dict[str, int] = {}
    split = 0
    for n, gid in enumerate(have, 1):
        a = pd.read_csv(files[gid], dtype={"game_id": str})
        if len(a) == 0:
            stats["games_not_split"] += 1
            continue
        r = split_game(a, roster.get(gid, {}), stats, tables=False)
        if r is None:
            continue
        split += 1
        for k in tot:
            for p, v in r[k].items():
                tot[k][int(p)] = tot[k].get(int(p), 0) + int(v)
        game_min += [(gid, int(p), s / 60) for p, s in r["secs"].items()]
        periods[gid] = r["periods"]
        log += r["log"]
        if n % 250 == 0:
            print(f"[INFO] {n} of {len(have)} games...", flush=True)

    plog = pd.DataFrame(log, columns=LOG_COLS)
    for c in LINEUP_COLS:
        plog[c] = plog[c].astype("Int64")
    gm = pd.DataFrame(game_min, columns=["GAME_ID", "PLAYER_ID", "Minutes"])
    box = gl[gl["GAME_ID"].isin(set(have))][["GAME_ID", "PLAYER_ID", "MIN", "TOV"]].copy()
    box["MIN"] = pd.to_numeric(box["MIN"], errors="coerce").fillna(0.0)
    box = box.groupby(["GAME_ID", "PLAYER_ID"], as_index=False)[["MIN", "TOV"]].sum()
    mg = box.merge(gm, on=["GAME_ID", "PLAYER_ID"], how="outer").fillna({"MIN": 0.0, "Minutes": 0.0, "TOV": 0})
    mg = mg[mg["GAME_ID"].isin(set(plog["game_id"]))]
    # a few old box scores don't add up to the game's length (2005-06 playoffs, 0040500113: 366 of
    # 480 minutes): left out of the minute checks and listed in the report
    length = pd.Series(periods).map(lambda n: 10 * (48 + 5 * max(n - 4, 0)))
    box_total = mg.groupby("GAME_ID")["MIN"].sum()
    bad_box = sorted(box_total.index[(box_total - length.reindex(box_total.index)).abs() > BOX_MINUTES_SLACK])
    mg_chk = mg[~mg["GAME_ID"].isin(bad_box)]

    ids = sorted(set(mg["PLAYER_ID"].astype(int)) | set(tot["off"]) | set(tot["tov"]))
    season_min = mg.groupby("PLAYER_ID")["Minutes"].sum()
    season_box = mg.groupby("PLAYER_ID")["MIN"].sum()
    out = pd.DataFrame({
        "PLAYER_ID": ids,
        "OffPoss": [tot["off"].get(i, 0) for i in ids],
        "DefPoss": [tot["def"].get(i, 0) for i in ids],
        "Turnovers": [tot["tov"].get(i, 0) for i in ids],
        "BadPassTurnovers": [tot["bp"].get(i, 0) for i in ids],
        "BadPassOutOfBoundsTurnovers": [tot["oob"].get(i, 0) for i in ids],
        "Minutes": [round(float(season_min.get(i, 0.0)), 2) for i in ids],
        "BoxMinutes": [round(float(season_box.get(i, 0.0)), 2) for i in ids],
    })
    for c in ["OffPoss", "DefPoss", "Turnovers", "BadPassTurnovers", "BadPassOutOfBoundsTurnovers"]:
        out[c] = out[c].astype("int64")
    box_tov = box.groupby("PLAYER_ID")["TOV"].sum()

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    n_games = len(have)
    split_share = split / n_games if n_games else 0.0
    gap = (mg_chk["Minutes"] - mg_chk["MIN"]).abs()
    min_close = float((gap <= MINUTES_TOLERANCE).mean()) if len(mg_chk) else 0.0
    min_close_1 = float((gap <= 1.0).mean()) if len(mg_chk) else 0.0
    min_gap = (float(abs(mg_chk["Minutes"].sum() - mg_chk["MIN"].sum()) / mg_chk["MIN"].sum())
               if len(mg_chk) and mg_chk["MIN"].sum() else 0.0)
    tov_diff = (out.set_index("PLAYER_ID")["Turnovers"] - box_tov.reindex(out["PLAYER_ID"]).fillna(0).values)
    tov_close = float((tov_diff.abs() <= 1).mean()) if len(out) else 0.0
    sub_unmatched = stats["subs_unmatched"] / stats["subs"] if stats["subs"] else 0.0
    team_min = mg["MIN"].sum() / 10 if len(mg) else 0.0   # five players a team, two teams
    poss_per_48 = float(len(plog) / 2 / team_min * 48) if team_min else 0.0
    worst = (mg_chk.assign(gap=(mg_chk["Minutes"] - mg_chk["MIN"]).abs()).sort_values("gap", ascending=False).head(5))
    if n_games and split_share < MIN_GAMES_SPLIT:
        problems.append(f"{split_share:.1%} of saved games split into possessions (< {MIN_GAMES_SPLIT:.1%}).")
    if len(mg_chk) and min_close < MIN_MINUTES_CLOSE:
        problems.append(f"Floor time within {MINUTES_TOLERANCE:.0f} minutes of the box score in {min_close:.1%} of "
                        f"player-games (< {MIN_MINUTES_CLOSE:.0%}).")
    if min_gap > MAX_MINUTES_TOTAL_GAP:
        problems.append(f"Season floor minutes differ from box-score minutes by {min_gap:.2%} (> {MAX_MINUTES_TOTAL_GAP:.1%}).")
    if len(out) and tov_close < MIN_TOV_CLOSE:
        problems.append(f"Turnovers within 1 of the box score for {tov_close:.1%} of players (< {MIN_TOV_CLOSE:.0%}).")
    if sub_unmatched > MAX_SUB_UNMATCHED:
        problems.append(f"{stats['subs_unmatched']} of {stats['subs']} substitutes not identified ({sub_unmatched:.2%}).")
    if len(plog) and not (POSS_PER_48_RANGE[0] <= poss_per_48 <= POSS_PER_48_RANGE[1]):
        problems.append(f"{poss_per_48:.1f} possessions per team per 48 minutes, outside {POSS_PER_48_RANGE}.")

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "season": season, "season_type": season_type, "ok": not problems,
        "games": int(len(games)), "games_saved": int(n_games), "games_split": int(split),
        "possessions": int(len(plog)), "possessions_per_48": round(poss_per_48, 2),
        "players": int(len(out)), "minutes_within_tolerance_rate": round(min_close, 4),
        "minutes_within_1_rate": round(min_close_1, 4),
        "minutes_total_gap": round(min_gap, 6), "games_box_minutes_off": bad_box,
        "largest_minute_gaps": [{"game_id": r.GAME_ID, "PLAYER_ID": int(r.PLAYER_ID), "floor": round(float(r.Minutes), 1),
                                 "box": round(float(r.MIN), 1)} for r in worst.itertuples(index=False)],
        "turnovers": int(out["Turnovers"].sum()), "box_turnovers": int(box_tov.sum()),
        "turnovers_within_1_rate": round(tov_close, 4),
        "bad_pass_turnovers": int(out["BadPassTurnovers"].sum() + out["BadPassOutOfBoundsTurnovers"].sum()),
        **{k: int(v) for k, v in stats.items()},
        "seconds": round(time.time() - t0, 1),
        "problems": problems, "output": out_path.replace("\\", "/"),
    }
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    os.replace(report_path + ".tmp", report_path)

    if problems:
        raise PbpPossessionsError(f"{season} {season_type}: " + " | ".join(problems))
    out.to_parquet(out_path + ".tmp", index=False)
    os.replace(out_path + ".tmp", out_path)
    plog.to_parquet(log_path + ".tmp", index=False)
    os.replace(log_path + ".tmp", log_path)
    print(f"[OK]   {season} {season_type}: {split} games, {len(plog):,} possessions ({poss_per_48:.1f} per 48 minutes), "
          f"floor time within 1 minute of the box score in {min_close_1:.1%} of player-games "
          f"(within {MINUTES_TOLERANCE:.0f}: {min_close:.1%}), "
          f"turnovers within 1 for {tov_close:.1%} of players, {stats['subs_unmatched']} substitutes not identified "
          f"({report['seconds']:.0f}s)")
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
