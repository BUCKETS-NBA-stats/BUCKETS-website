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
    miss waiting for a rebound, or had held it for END_PERIOD_MIN_SECONDS or more. 2025-26 on, NBA.com
    logs end-of-quarter heaves as a team event; they count as shots. A possession that ends on free
    throws (or on the rebound of a missed last free throw) goes to the five players on the floor when
    the foul was called, so players subbed in before the free throws don't get it.

Turnovers
    Every turnover NBA.com puts on a player ("no turnover" rows left out). Bad passes: live feed "bad pass"
    and out-of-bounds turnovers described as a bad pass; playbyplayv3 "Bad Pass", "Out of Bounds - Bad
    Pass Turnover", and "Lost Ball" turnovers with a steal logged at the same moment.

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
import re
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from nba_api.stats.endpoints import leaguegamelog

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

# (importing nba_pbp_shots also sets stdout to UTF-8)
from scripts.ingest.nba_pbp_shots import SPECIAL_FT_KINDS, _tokens, match_assister, with_retries  # noqa: E402

END_PERIOD_MIN_SECONDS = 12.0   # a quiet end of period counts as a possession if the team held the ball this long
FIRST_TEAM_ID = 1610612737      # team rows in playbyplayv3 carry the team ID as person_id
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
NAME_FIXES = {"Seung-Jin": "Ha"}   # playbyplayv3 names Ha Seung-Jin by his given name

SUB_RE = re.compile(r"SUB: (?P<pin>.+?) FOR (.+)$")
SUB_LIVE_RE = re.compile(r"\[\w+\] substitution (.+?) replaced by (?P<pin>.+)$")   # some 2019-20 live-feed files
SUFFIX_RE = re.compile(r" (Sr\.?|Jr\.?|II|III|IV)(?: |$)")
ON_COURT_ACTS = {"2pt", "3pt", "madeshot", "missedshot", "freethrow", "rebound", "turnover", "foul",
                 "violation", "jumpball", "steal", "block"}
LINEUP_COLS = [f"off{i}" for i in range(1, 6)] + [f"def{i}" for i in range(1, 6)]
LOG_COLS = ["game_id", "period", "team_id", "opp_id", "start_s", "end_s", "end_how"] + LINEUP_COLS


class PbpPossessionsError(RuntimeError):
    pass


def clock_s(c) -> float:
    m = re.match(r"PT(\d+)M([\d.]+)S", str(c))
    return int(m.group(1)) * 60 + float(m.group(2)) if m else np.nan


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


def split_game(a: pd.DataFrame, roster: dict[int, list[tuple[int, str]]], stats: dict) -> dict | None:
    """One game's possessions, floor time and turnovers. None if the game doesn't show two teams."""
    a = a.copy()
    a["at"] = a["action_type"].astype(str).str.lower().str.replace(" ", "")
    a["st"] = a["sub_type"].astype("string").str.lower().fillna("")
    a["ds"] = a["descriptor"].astype("string").str.lower().fillna("")
    # sub-type and descriptor without spaces or hyphens: 2019-20's live feed writes "badpass", "outofbounds"
    a["stk"] = a["st"].str.replace(r"[ \-]", "", regex=True)
    a["dsk"] = a["ds"].str.replace(r"[ \-]", "", regex=True)
    a["desc"] = a["description"].astype("string").fillna("")
    a["pid"] = pd.to_numeric(a["person_id"], errors="coerce").fillna(0).astype("int64")
    a["tid"] = pd.to_numeric(a["team_id"], errors="coerce").fillna(0).astype("int64")
    a["aid"] = pd.to_numeric(a["assist_id"], errors="coerce").fillna(0).astype("int64")
    team_row = a["pid"] >= FIRST_TEAM_ID
    a.loc[team_row & (a["tid"] == 0), "tid"] = a.loc[team_row & (a["tid"] == 0), "pid"]
    a.loc[team_row, "pid"] = 0
    a["period"] = pd.to_numeric(a["period"], errors="coerce").astype(int)
    a["sec"] = a["clock"].map(clock_s)
    # the file's row order is the order of play (action numbers aren't always in order)
    a = a.reset_index(drop=True).rename_axis("row").sort_values(["period", "row"], kind="stable").reset_index(drop=True)
    teams = sorted(t for t in a["tid"].unique() if t >= FIRST_TEAM_ID)
    if len(teams) != 2:
        stats["games_not_split"] += 1
        return None
    other = {teams[0]: teams[1], teams[1]: teams[0]}
    pid_team: dict[int, int] = {}
    for r in a[(a["pid"] > 0) & (a["tid"] > 0)][["pid", "tid"]].drop_duplicates().itertuples(index=False):
        pid_team[r.pid] = r.tid
    for t, pl in roster.items():
        for p, _ in pl:
            pid_team.setdefault(p, t)

    # free throws: which are part of a trip, which is the last, which are and-ones
    is_ft = a["at"] == "freethrow"
    v3k = a["st"].str.extract(r"free throw (.+?)(?: \d of \d)?$")[0]
    kind = a["ds"].where(a["ds"] != "", v3k).map(SPECIAL_FT_KINDS)
    of = a["st"].str.extract(r"(\d) ?of ?(\d)")
    a["ft_k"] = pd.to_numeric(of[0], errors="coerce")
    a["ft_n"] = pd.to_numeric(of[1], errors="coerce")
    a["ft_special"] = is_ft & (kind.notna() | a["st"].str.contains("technical"))
    made_live = a["shot_result"].astype("string").str.contains("Made")
    a["made"] = made_live.where(a["shot_result"].notna(), ~a["desc"].str.startswith("MISS")).fillna(False).astype(bool)
    is_fg = (a["is_field_goal"].astype(str).isin(["1", "1.0", "True"])) | a["at"].isin(["2pt", "3pt", "madeshot", "missedshot"])
    a["is_fg"] = is_fg & ~is_ft
    one_shot = is_ft & ~a["ft_special"] & (a["ft_n"] == 1)
    and1 = set(zip(a.loc[one_shot, "period"], a.loc[one_shot, "clock"], a.loc[one_shot, "tid"]))

    # substitutions: row -> (team, player out, player in)
    # (some 2019-20 live-feed files log only the player going out, with "SUB: X FOR Y" as in playbyplayv3
    # or "[UTA] substitution X replaced by Y";
    # a substitution between periods there can have no text: its incoming player starts the period)
    subs: dict[int, tuple[int, int | None, int | None]] = {}
    sub_rows = a["at"] == "substitution"
    both_rows = bool((sub_rows & (a["st"] == "in")).any())
    first_sec = a.groupby("period")["sec"].transform("max")
    break_out: set[int] = set()   # rows: a player out between periods, no incoming player named
    for i, r in a[sub_rows].iterrows():
        stats["subs"] += 1
        if r["st"] in ("in", "out") and both_rows:   # live feed: one row each, both by ID
            subs[i] = (r["tid"], r["pid"] if r["st"] == "out" else None, r["pid"] if r["st"] == "in" else None)
            continue
        if r["desc"] == "" and r["sec"] == first_sec[i]:
            break_out.add(i)
            subs[i] = (r["tid"], r["pid"] or None, None)
            continue
        m = SUB_RE.match(r["desc"]) or SUB_LIVE_RE.match(r["desc"])
        nm = NAME_FIXES.get(m.group("pin").strip(), m.group("pin").strip()) if m else None
        team_players = [(p, n.replace("'", "")) for p, n in roster.get(int(r["tid"]), [])]
        pin = match_assister(nm.replace("'", ""), team_players) if m else None
        if pin is None and m:   # how this game's own text names him ("Yue" for Sun Sun)
            tm = a[(a["tid"] == r["tid"]) & (a["pid"] > 0) & (a["at"] != "substitution")]
            txt = tm["desc"].str.replace(r"^MISS ", "", regex=True)
            named = txt.str.startswith(nm + " ")
            if not SUFFIX_RE.search(nm):   # "Morris" is Markieff when Marcus is "Morris Sr." (2012-13 to 2014-15)
                named &= ~txt.str.match(re.escape(nm) + SUFFIX_RE.pattern)
            hit = set(tm.loc[named, "pid"])
            pin = hit.pop() if len(hit) == 1 else None
        if pin is None and m:   # the one player his team used who shows up nowhere else by ID
            ids_seen = set(a["pid"])
            left = [p for p, _ in roster.get(int(r["tid"]), []) if p not in ids_seen]
            pin = left[0] if len(left) == 1 else None
        if pin is None and m:   # teammates with his name (the Lopez twins, as "Lopez"): the one not on the floor
            t_nm = _tokens(nm)
            cands = tuple(p for p, n in team_players if t_nm and _tokens(n)[-len(t_nm):] == t_nm and p != r["pid"])
            pin = cands if len(cands) > 1 else (cands[0] if cands else None)   # "Lopez replaced by Lopez"
        if pin is None:
            stats["subs_unmatched"] += 1
        subs[i] = (r["tid"], r["pid"] or None, pin)

    # turnovers; some 2019-20 live-feed files (the bubble playoffs) log offensive fouls with no turnover
    # row: there the foul is the turnover
    a["is_tov"] = (a["at"] == "turnover") & ~a["stk"].str.contains("noturnover")
    off_foul = (a["action_type"] == "foul") & a["stk"].str.startswith("offensive")
    if off_foul.any() and not (a["is_tov"] & (a["stk"] == "offensivefoul")).any():
        a.loc[off_foul, "is_tov"] = True
        stats["offensive_fouls_as_turnovers"] = stats.get("offensive_fouls_as_turnovers", 0) + int(off_foul.sum())

    tech = (a["st"].str.contains("technical") | a["desc"].str.contains("T.FOUL|Technical|Ejection", regex=True)
            | a["at"].isin(["ejection"]))
    acts = a["at"].isin(ON_COURT_ACTS) & ~tech & (a["pid"] > 0) & ~a["ft_special"]

    # rows where each player shows up (an action, an assist, or being subbed out), for telling apart
    # teammates who share the name in the text
    seen_at: dict[int, list[int]] = {}
    for i in a.index[acts]:
        seen_at.setdefault(int(a.at[i, "pid"]), []).append(i)
    for i in a.index[a["aid"] > 0]:
        seen_at.setdefault(int(a.at[i, "aid"]), []).append(i)
    for i, (_, po, _) in subs.items():
        if po:
            seen_at.setdefault(int(po), []).append(i)
    for v in seen_at.values():
        v.sort()
    periods_by_row = a["period"].to_numpy()

    def pick(cands: tuple, i: int, out: set[int]) -> int | None:
        """The one of cands coming in at row i: not in out; if more than one, the first to show up next."""
        left = [c for c in cands if c not in out]
        if len(left) > 1:
            nxt = {}
            for c in left:
                later = [j for j in seen_at.get(c, []) if j > i and periods_by_row[j] == periods_by_row[i]]
                nxt[c] = later[0] if later else None
            have = sorted((j, c) for c, j in nxt.items() if j is not None)
            left = [have[0][1]] if have and (len(have) == 1 or have[0][0] < have[1][0]) else left
        return left[0] if len(left) == 1 else None

    gid = str(a["game_id"].iloc[0]).zfill(10)
    off_poss: dict[int, int] = {}
    def_poss: dict[int, int] = {}
    secs: dict[int, float] = {}
    log: list[tuple] = []
    on: dict[int, set[int]] = {t: set() for t in teams}
    for per, g in a.groupby("period", sort=True):
        # starters: players who show up before being subbed in
        start: dict[int, list[int]] = {t: [] for t in teams}
        subbed_in: dict[int, set[int]] = {t: set() for t in teams}
        for i, r in g.iterrows():
            if i in subs:
                t, po, pi = subs[i]
                if po and t in start and po not in subbed_in[t] and po not in start[t] and i not in break_out:
                    start[t].append(po)
                if isinstance(pi, tuple) and t in start:   # one who hasn't shown up this period
                    pi = pick(pi, i, set(start[t]) | subbed_in[t])
                if pi and t in subbed_in:
                    subbed_in[t].add(pi)
                continue
            cand = ([r["pid"]] if acts[i] else []) + ([r["aid"]] if r["aid"] > 0 else [])
            for p in cand:
                t = pid_team.get(p)
                if t in start and p not in subbed_in[t] and p not in start[t]:
                    start[t].append(p)
        for t in teams:
            s = start[t]
            if len(s) < 5:
                stats["short_lineups"] += 1
                for p in list(on[t]):   # from the end of the previous period
                    if len(s) >= 5:
                        break
                    if p not in s and p not in subbed_in[t]:
                        s.append(p)
                if len(s) < 5:
                    stats["short_after_carry"] += 1
            if len(s) > 5:
                stats["long_lineups"] += 1
                s = s[:5]
            on[t] = set(s)

        ball = None          # team with the ball
        active = False       # it has done something since the last possession ended
        pending_miss = None  # team with a missed shot or missed last free throw waiting for a rebound
        pending_ft = False
        last_end = g["sec"].iloc[0] if len(g) else 720.0
        foul_lu: dict[int, tuple[set[int], set[int]]] = {}   # team shooting -> (its five, defence's five) at the foul

        def end(t: int, sec: float, how: str, lu: tuple[set[int], set[int]] | None = None) -> None:
            nonlocal ball, active, last_end, pending_miss, pending_ft
            o, d = lu if lu is not None else (on[t], on[other[t]])
            for p in o:
                off_poss[p] = off_poss.get(p, 0) + 1
            for p in d:
                def_poss[p] = def_poss.get(p, 0) + 1
            os_, ds_ = sorted(o)[:5], sorted(d)[:5]
            log.append((gid, int(per), int(t), int(other[t]), float(last_end), float(sec), how,
                        *(os_ + [None] * (5 - len(os_))), *(ds_ + [None] * (5 - len(ds_)))))
            foul_lu.pop(t, None)
            ball, active, last_end, pending_miss, pending_ft = other[t], False, sec, None, False

        prev_sec = g["sec"].iloc[0] if len(g) else 720.0
        for i, r in g.iterrows():
            t, sec = r["tid"], r["sec"]
            if pd.notna(sec) and pd.notna(prev_sec) and prev_sec >= sec:
                for tt in teams:
                    for p in on[tt]:
                        secs[p] = secs.get(p, 0.0) + prev_sec - sec
                prev_sec = sec
            if i in subs:
                tt, po, pi = subs[i]
                if tt in on:
                    if po:
                        on[tt].discard(po)
                    if isinstance(pi, tuple):   # one not on the floor
                        pi = pick(pi, i, on[tt])
                        if pi is None:
                            stats["subs_unmatched"] += 1
                    if pi:
                        on[tt].add(pi)
                continue
            if t not in other:
                continue
            at = r["at"]
            if at == "foul" and not tech[i]:
                foul_lu[other[t]] = (set(on[other[t]]), set(on[t]))
            if r["is_fg"]:
                ball, active = t, True
                if r["made"]:
                    if (r["period"], r["clock"], t) in and1:
                        pending_miss = None
                    else:
                        end(t, sec, "made_fg")
                else:
                    pending_miss, pending_ft = t, False
            elif at == "heave":      # 2025-26 on: end-of-quarter heaves, logged as a team event
                ball, active, pending_miss, pending_ft = t, True, t, False
            elif at == "freethrow" and not r["ft_special"]:
                ball, active = t, True
                if pd.notna(r["ft_n"]) and r["ft_k"] == r["ft_n"]:
                    if r["made"]:
                        end(t, sec, "ft", foul_lu.get(t))
                    else:
                        pending_miss, pending_ft = t, True
            elif at == "rebound":
                if pending_miss is not None:
                    if t != pending_miss:
                        end(pending_miss, sec, "def_reb", foul_lu.get(pending_miss) if pending_ft else None)
                    else:
                        ball, active, pending_miss, pending_ft = t, True, None, False
            elif r["is_tov"]:
                end(t, sec, "turnover")
        if ball is not None and len(g):
            if active or pending_miss is not None or last_end - g["sec"].iloc[-1] >= END_PERIOD_MIN_SECONDS:
                end(ball, 0.0, "period_end")

    # turnovers on players; a steal logged at the same moment within the next two rows
    tv = a[a["is_tov"] & (a["pid"] > 0)]
    is_stl = (a["at"] == "steal") | a["desc"].str.contains("STEAL")
    key = list(zip(a["period"], a["clock"]))
    stolen = pd.Series([any(j < len(a) and is_stl.iat[j] and key[j] == key[i] for j in (i + 1, i + 2)) for i in tv.index],
                       index=tv.index, dtype=bool)
    live_row = tv["action_type"].isin(["turnover", "foul"])   # the live feed writes action types in lower case
    bp = (tv["stk"] == "badpass").where(live_row, (tv["stk"] == "badpass") | ((tv["stk"] == "posslostballturnover") & stolen))
    oob = ((tv["stk"] == "outofbounds") & (tv["dsk"] == "badpass")).where(live_row, tv["stk"] == "outofboundsbadpassturnover")
    return {"off": off_poss, "def": def_poss, "secs": secs, "log": log, "periods": int(a["period"].max()),
            "tov": tv.groupby("pid").size(), "bp": tv[bp].groupby("pid").size(), "oob": tv[oob].groupby("pid").size()}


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
        r = split_game(a, roster.get(gid, {}), stats)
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
