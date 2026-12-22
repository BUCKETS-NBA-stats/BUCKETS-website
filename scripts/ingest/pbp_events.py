"""
scripts/ingest/pbp_events.py

One way to read NBA.com's play-by-play, for every number we take from it. Reads one saved game
(assets/data/raw/{season}/{season_type_slug}/pbp_games/{game_id}.csv, from scripts/ingest/nba_pbp_shots.py)
in two steps:

1. read_game: every action in the order of play, with the same columns for both feeds (the live feed
   from 2019-20, playbyplayv3 before): what kind of action, team and player, points, shot details,
   free-throw details, turnovers with who stole the ball, missed shots with who blocked them,
   substitutions with the players going out and coming in.
2. split_possessions: who is on the floor and where each possession starts and ends. Every action gets
   the number of its team's possession; each missed shot gets the rebound that followed. One row per
   possession: offence and defence, start and end, how it ended and who ended it, points, the opponent's
   next possession, and the ten players on the floor.

Every number is then a sum over these two tables: players' offensive and defensive possessions,
turnovers and bad passes (scripts/ingest/nba_pbp_possessions.py), the opponent's points after each way
a possession ends, and anything else we take from the play-by-play later.

The rules (who is on the floor, when a possession ends, which turnovers are bad passes) are in the
docstring of scripts/ingest/nba_pbp_possessions.py. split_game is read_game, then split_possessions,
then the turnover counts; with tables=False it skips the possession and event tables.
"""

import os
import re
import sys
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.nba_pbp_shots import SPECIAL_FT_KINDS, _tokens, match_assister  # noqa: E402

END_PERIOD_MIN_SECONDS = 12.0   # a quiet end of period counts as a possession if the team held the ball this long
FIRST_TEAM_ID = 1610612737      # team rows in playbyplayv3 carry the team ID as person_id
NAME_FIXES = {"Seung-Jin": "Ha"}   # playbyplayv3 names Ha Seung-Jin by his given name

SUB_RE = re.compile(r"SUB: (?P<pin>.+?) FOR (.+)$")
SUB_LIVE_RE = re.compile(r"\[\w+\] substitution (.+?) replaced by (?P<pin>.+)$")   # some 2019-20 live-feed files
SUFFIX_RE = re.compile(r" (Sr\.?|Jr\.?|II|III|IV)(?: |$)")
ON_COURT_ACTS = {"2pt", "3pt", "madeshot", "missedshot", "freethrow", "rebound", "turnover", "foul",
                 "violation", "jumpball", "steal", "block"}
LINEUP_COLS = [f"off{i}" for i in range(1, 6)] + [f"def{i}" for i in range(1, 6)]
LOG_COLS = ["game_id", "period", "team_id", "opp_id", "start_s", "end_s", "end_how"] + LINEUP_COLS
POSS_COLS = (["game_id", "poss_id"] + LOG_COLS[1:7] + ["end_row", "ended_by", "points", "next_opp_poss"]
             + LINEUP_COLS)
EVENT_COLS = ["game_id", "row", "period", "sec", "clock", "action_number", "team_id", "player_id", "kind",
              "made", "points", "three", "shot_distance", "shot_desc", "qualifiers", "assist_id",
              "ft_k", "ft_n", "ft_kind", "ft_special", "technical", "and1", "tov_type", "stolen_by",
              "blocked_by", "sub_out", "sub_in", "poss_id", "rebound_row", "offensive_rebound", "source"]


def clock_s(c) -> float:
    m = re.match(r"PT(\d+)M([\d.]+)S", str(c))
    return int(m.group(1)) * 60 + float(m.group(2)) if m else np.nan


@dataclass
class Game:
    a: pd.DataFrame                     # every action, in the order of play (index = row)
    gid: str
    teams: list
    other: dict
    pid_team: dict
    subs: dict                          # row -> (team, player out, player in | candidates)
    break_out: set
    tech: pd.Series
    acts: pd.Series
    seen_at: dict = field(default_factory=dict)

    def pick(self, cands: tuple, i: int, out: set) -> int | None:
        """The one of cands coming in at row i: not in out; if more than one, the first to show up next."""
        per = self.a["period"].to_numpy()
        left = [c for c in cands if c not in out]
        if len(left) > 1:
            nxt = {}
            for c in left:
                later = [j for j in self.seen_at.get(c, []) if j > i and per[j] == per[i]]
                nxt[c] = later[0] if later else None
            have = sorted((j, c) for c, j in nxt.items() if j is not None)
            left = [have[0][1]] if have and (len(have) == 1 or have[0][0] < have[1][0]) else left
        return left[0] if len(left) == 1 else None


# ── 1. Read a game ──────────────────────────────────────────────────────────────────────────────

def read_game(a: pd.DataFrame, roster: dict[int, list[tuple[int, str]]], stats: dict,
              tables: bool = True) -> Game | None:
    """One game's actions with the same columns for both feeds (without tables, only the columns the
    possession split needs). None if the game doesn't show two teams."""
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
    a["ft_kind"] = kind.where(is_ft).where(~(is_ft & a["st"].str.contains("technical")), "technical")
    made_live = a["shot_result"].astype("string").str.contains("Made")
    a["made"] = made_live.where(a["shot_result"].notna(), ~a["desc"].str.startswith("MISS")).fillna(False).astype(bool)
    is_fg = (a["is_field_goal"].astype(str).isin(["1", "1.0", "True"])) | a["at"].isin(["2pt", "3pt", "madeshot", "missedshot"])
    a["is_fg"] = is_fg & ~is_ft
    one_shot = is_ft & ~a["ft_special"] & (a["ft_n"] == 1)
    and1 = set(zip(a.loc[one_shot, "period"], a.loc[one_shot, "clock"], a.loc[one_shot, "tid"]))
    a["and1"] = [(p, c, t) in and1 for p, c, t in zip(a["period"], a["clock"], a["tid"])]
    a["and1"] &= a["is_fg"] & a["made"] | one_shot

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

    gid = str(a["game_id"].iloc[0]).zfill(10)
    g = Game(a=a, gid=gid, teams=teams, other=other, pid_team=pid_team, subs=subs, break_out=break_out,
             tech=tech, acts=acts, seen_at=seen_at)
    if not tables:
        return g

    # ── columns every consumer can use (none of these change the possession split) ──
    a["technical"] = tech
    a["three"] = a["is_fg"] & ((a["at"] == "3pt") | a["three"].astype(str).isin(["True", "1", "1.0"]))
    a["points"] = np.where(a["is_fg"] & a["made"], np.where(a["three"], 3, 2), 0)
    a.loc[is_ft & a["made"] & ~(a["ft_kind"] == "technical"), "points"] = 1
    a["shot_desc"] = (a["st"] + " " + a["ds"]).str.strip().where(a["is_fg"])
    is_stl = (a["at"] == "steal") | a["desc"].str.contains("STEAL")
    is_blk = (a["at"] == "block") | a["desc"].str.contains(" BLOCK ")
    key = list(zip(a["period"], a["clock"]))
    n = len(a)

    def near(i, mask, rows):
        for j in rows:
            if 0 <= j < n and mask.iat[j] and key[j] == key[i]:
                return int(a.at[j, "pid"]) or None
        return None
    a["stolen_by"] = [near(i, is_stl, (i + 1, i + 2)) if a.at[i, "is_tov"] else None for i in range(n)]
    a["blocked_by"] = [near(i, is_blk, (i + 1, i - 1, i + 2, i - 2)) if a.at[i, "is_fg"] and not a.at[i, "made"]
                       else None for i in range(n)]
    a["tov_type"] = a["stk"].where(a["is_tov"])
    a["kind"] = np.select(
        [a["is_fg"], a["at"] == "heave", is_ft, a["at"] == "rebound", a["is_tov"], is_stl, is_blk,
         a["at"] == "foul", sub_rows, a["at"] == "violation", a["at"].isin(["jumpball"]), a["at"] == "period"],
        ["shot", "heave", "free_throw", "rebound", "turnover", "steal", "block", "foul", "substitution",
         "violation", "jump_ball", "period"], "other")
    a["sub_out"] = pd.array([subs[i][1] if i in subs else None for i in range(n)], dtype="Int64")
    a["sub_in"] = pd.array([subs[i][2] if i in subs and not isinstance(subs[i][2], tuple) else None
                            for i in range(n)], dtype="Int64")
    return g


# ── 2. Split into possessions ───────────────────────────────────────────────────────────────────

def split_possessions(g: Game, stats: dict, tables: bool = True) -> dict:
    """Who is on the floor, and every possession. Returns players' possessions and seconds on the floor,
    the possession log (LOG_COLS, as nba_pbp_possessions.py writes it) and, with tables, the possession
    table (POSS_COLS) and the event table (EVENT_COLS)."""
    a, teams, other, subs, acts, tech = g.a, g.teams, g.other, g.subs, g.acts, g.tech
    gid = g.gid
    off_poss: dict[int, int] = {}
    def_poss: dict[int, int] = {}
    secs: dict[int, float] = {}
    log: list[tuple] = []
    extra: list[tuple] = []           # per possession: end_row, ended_by
    reb_row = np.full(len(a), -1)     # on a missed shot or missed last free throw: the row of its rebound
    reb_off = np.full(len(a), -1)     # on a rebound after a miss: 1 offensive, 0 defensive
    on: dict[int, set[int]] = {t: set() for t in teams}
    for per, gp in a.groupby("period", sort=True):
        # starters: players who show up before being subbed in
        start: dict[int, list[int]] = {t: [] for t in teams}
        subbed_in: dict[int, set[int]] = {t: set() for t in teams}
        for i, r in gp.iterrows():
            if i in subs:
                t, po, pi = subs[i]
                if po and t in start and po not in subbed_in[t] and po not in start[t] and i not in g.break_out:
                    start[t].append(po)
                if isinstance(pi, tuple) and t in start:   # one who hasn't shown up this period
                    pi = g.pick(pi, i, set(start[t]) | subbed_in[t])
                if pi and t in subbed_in:
                    subbed_in[t].add(pi)
                continue
            cand = ([r["pid"]] if acts[i] else []) + ([r["aid"]] if r["aid"] > 0 else [])
            for p in cand:
                t = g.pid_team.get(p)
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
        pending_row = -1     # the row of that miss
        last_end = gp["sec"].iloc[0] if len(gp) else 720.0
        foul_lu: dict[int, tuple[set[int], set[int]]] = {}   # team shooting -> (its five, defence's five) at the foul

        def end(t: int, sec: float, how: str, row: int, by, lu: tuple[set[int], set[int]] | None = None) -> None:
            nonlocal ball, active, last_end, pending_miss, pending_ft, pending_row
            o, d = lu if lu is not None else (on[t], on[other[t]])
            for p in o:
                off_poss[p] = off_poss.get(p, 0) + 1
            for p in d:
                def_poss[p] = def_poss.get(p, 0) + 1
            os_, ds_ = sorted(o)[:5], sorted(d)[:5]
            log.append((gid, int(per), int(t), int(other[t]), float(last_end), float(sec), how,
                        *(os_ + [None] * (5 - len(os_))), *(ds_ + [None] * (5 - len(ds_)))))
            extra.append((int(row), int(by) if by else None))
            foul_lu.pop(t, None)
            ball, active, last_end, pending_miss, pending_ft, pending_row = other[t], False, sec, None, False, -1

        prev_sec = gp["sec"].iloc[0] if len(gp) else 720.0
        for i, r in gp.iterrows():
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
                        pi = g.pick(pi, i, on[tt])
                        if pi is None:
                            stats["subs_unmatched"] += 1
                        elif tables:
                            a.at[i, "sub_in"] = pi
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
                    if r["and1"]:
                        pending_miss = None
                    else:
                        end(t, sec, "made_fg", i, r["pid"])
                else:
                    pending_miss, pending_ft, pending_row = t, False, i
            elif at == "heave":      # 2025-26 on: end-of-quarter heaves, logged as a team event
                ball, active, pending_miss, pending_ft, pending_row = t, True, t, False, i
            elif at == "freethrow" and not r["ft_special"]:
                ball, active = t, True
                if pd.notna(r["ft_n"]) and r["ft_k"] == r["ft_n"]:
                    if r["made"]:
                        end(t, sec, "ft", i, r["pid"], foul_lu.get(t))
                    else:
                        pending_miss, pending_ft, pending_row = t, True, i
            elif at == "rebound":
                if pending_miss is not None:
                    if pending_row >= 0:
                        reb_row[pending_row] = i
                    reb_off[i] = int(t == pending_miss)
                    if t != pending_miss:
                        shooter = a.at[pending_row, "pid"] if pending_row >= 0 else None
                        end(pending_miss, sec, "def_reb", i, shooter, foul_lu.get(pending_miss) if pending_ft else None)
                    else:
                        ball, active, pending_miss, pending_ft, pending_row = t, True, None, False, -1
            elif r["is_tov"]:
                end(t, sec, "turnover", i, r["pid"])
        if ball is not None and len(gp):
            if active or pending_miss is not None or last_end - gp["sec"].iloc[-1] >= END_PERIOD_MIN_SECONDS:
                end(ball, 0.0, "period_end", gp.index[-1], None)

    if not tables:
        return {"off": off_poss, "def": def_poss, "secs": secs, "log": log}

    # ── tables ──
    plog = pd.DataFrame(log, columns=LOG_COLS)
    poss = plog.copy()
    poss.insert(1, "poss_id", np.arange(len(poss)))
    poss["end_row"] = [e[0] for e in extra]
    poss["ended_by"] = pd.array([e[1] for e in extra], dtype="Int64")
    # an action belongs to the possession in progress, the action that ends it included
    ev = a
    ends_all = poss["end_row"].to_numpy()
    k = np.searchsorted(ends_all, ev.index.to_numpy(), side="left")
    ev["poss_id"] = pd.array([int(x) if x < len(ends_all) else None for x in k], dtype="Int64")
    # points go to the scoring team's possession in progress or next (a flagrant's free throws during the
    # other team's possession start the scorer's next one)
    pts = {}
    for t in teams:
        mine = poss[poss["team_id"] == t]
        rows = ev.index[(ev["tid"] == t) & (ev["points"] > 0)].to_numpy()
        kk = np.searchsorted(mine["end_row"].to_numpy(), rows, side="left")
        for x, r in zip(kk, rows):
            if x < len(mine):
                pid_ = int(mine["poss_id"].iat[x])
                pts[pid_] = pts.get(pid_, 0) + int(ev.at[r, "points"])
    poss["points"] = [pts.get(int(x), 0) for x in poss["poss_id"]]
    # the opponent's next possession in the game
    nxt = {}
    for t in teams:
        theirs = poss.loc[poss["team_id"] == other[t], "poss_id"].to_numpy()
        for x in poss.loc[poss["team_id"] == t, "poss_id"]:
            j = np.searchsorted(theirs, x, side="right")
            nxt[int(x)] = int(theirs[j]) if j < len(theirs) else None
    poss["next_opp_poss"] = pd.array([nxt.get(int(x)) for x in poss["poss_id"]], dtype="Int64")
    ev["rebound_row"] = pd.array([int(x) if x >= 0 else None for x in reb_row], dtype="Int64")
    ev["offensive_rebound"] = pd.array([bool(x) if x >= 0 else None for x in reb_off], dtype="boolean")
    src = ev["source"].fillna("live") if "source" in ev else pd.Series("live", index=ev.index)
    events = pd.DataFrame({
        "game_id": gid, "row": ev.index, "period": ev["period"], "sec": ev["sec"], "clock": ev["clock"],
        "action_number": ev["action_number"], "team_id": ev["tid"], "player_id": ev["pid"], "kind": ev["kind"],
        "made": ev["made"] & ev["kind"].isin(["shot", "free_throw"]), "points": ev["points"], "three": ev["three"],
        "shot_distance": pd.to_numeric(ev["shot_distance"], errors="coerce").where(ev["is_fg"]),
        "shot_desc": ev["shot_desc"], "qualifiers": ev["qualifiers"].where(ev["is_fg"]),
        "assist_id": ev["aid"].where(ev["aid"] > 0).astype("Int64"),
        "ft_k": ev["ft_k"], "ft_n": ev["ft_n"], "ft_kind": ev["ft_kind"], "ft_special": ev["ft_special"],
        "technical": ev["technical"], "and1": ev["and1"], "tov_type": ev["tov_type"],
        "stolen_by": pd.array(ev["stolen_by"], dtype="Int64"), "blocked_by": pd.array(ev["blocked_by"], dtype="Int64"),
        "sub_out": ev["sub_out"], "sub_in": ev["sub_in"], "poss_id": ev["poss_id"], "rebound_row": ev["rebound_row"],
        "offensive_rebound": ev["offensive_rebound"], "source": src,
    })[EVENT_COLS]
    return {"off": off_poss, "def": def_poss, "secs": secs, "log": log, "possessions": poss[POSS_COLS],
            "events": events}


def turnovers(g: Game) -> dict:
    """Turnovers on players, bad passes and out-of-bounds bad passes (nba_pbp_possessions.py's columns)."""
    a = g.a
    tv = a[a["is_tov"] & (a["pid"] > 0)]
    is_stl = (a["at"] == "steal") | a["desc"].str.contains("STEAL")
    key = list(zip(a["period"], a["clock"]))
    stolen = pd.Series([any(j < len(a) and is_stl.iat[j] and key[j] == key[i] for j in (i + 1, i + 2)) for i in tv.index],
                       index=tv.index, dtype=bool)
    live_row = tv["action_type"].isin(["turnover", "foul"])   # the live feed writes action types in lower case
    bp = (tv["stk"] == "badpass").where(live_row, (tv["stk"] == "badpass") | ((tv["stk"] == "posslostballturnover") & stolen))
    oob = ((tv["stk"] == "outofbounds") & (tv["dsk"] == "badpass")).where(live_row, tv["stk"] == "outofboundsbadpassturnover")
    return {"tov": tv.groupby("pid").size(), "bp": tv[bp].groupby("pid").size(), "oob": tv[oob].groupby("pid").size()}


def split_game(a: pd.DataFrame, roster: dict[int, list[tuple[int, str]]], stats: dict,
               tables: bool = True) -> dict | None:
    """One game's possessions, floor time and turnovers (and, with tables, the possession and event
    tables). None if the game doesn't show two teams."""
    g = read_game(a, roster, stats, tables)
    if g is None:
        return None
    out = split_possessions(g, stats, tables)
    out["periods"] = int(g.a["period"].max())
    out.update(turnovers(g))
    return out
