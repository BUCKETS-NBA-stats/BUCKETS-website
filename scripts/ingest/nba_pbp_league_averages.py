"""
scripts/ingest/nba_pbp_league_averages.py

The league's half-court points per play, half-court offensive rebound rate and putback points per play
for one season type, counted from the saved play-by-play. The calculation uses them for the turnover
charge (offensive rebound rate x putback points per play: the expected value of the offensive rebound
chance a miss gets and a turnover doesn't) and for the worth of a transition pass (transition points per
play / half-court points per play). Needs no downloads: it reads the games scripts/ingest/nba_pbp_shots.py
saved and the player game log scripts/ingest/nba_pbp_possessions.py saved (run both first).

We follow Cleaning the Glass's definitions (stats guide), which these numbers used to come from:

Plays
    A possession is split into plays: a play ends at a shot, a trip to the free-throw line or a turnover,
    and an offensive rebound starts a new play. Plays with no shot, free throw or turnover (a quiet end of
    a period) are left out.

Left out
    Garbage time: the 4th quarter, with a lead of 25 or more from 12:00 to 9:00 left, 20 or more from 9:00
    to 6:00, or 10 or more after that, and two or fewer of the game's starters on the floor between both
    teams. It lasts while the lead stays over the line, whoever comes back on. And the possessions most
    likely to end in a heave: those starting with 4 seconds or less left in quarters 1-3.

Kinds of play
    Transition: the possession's first play, when its shot, free-throw trip or turnover comes within 7
    seconds of the play that gave the ball over (the steal or turnover, the missed shot the defence
    rebounded, the made basket or last free throw). Not at the start of a period.
    Putback: a play after an offensive rebound by a player, when its shot, free-throw trip or turnover comes
    within 6 seconds of the missed shot. A quick putback after a transition miss is transition. After a
    rebound credited to the team (the ball went out of bounds) the defence sets during the inbound: half
    court.
    Half court: every other play.

    Cleaning the Glass tells whether the defence is set; the play-by-play only has the clock, so we use
    time. The two windows were set so the shares of plays match the ones Cleaning the Glass publishes
    (half court about 79% of plays, transition about 15% of possessions, about 18 putbacks per 100
    half-court misses in 2024-25). We time each play from the missed shot, not the rebound: NBA.com's
    2026-27 feed often gives the rebound the shot's clock, and the older feed's gaps between shot and
    rebound are about a second shorter.

Values
    hc_pts_per_play       points on half-court plays / half-court plays
    hc_oreb_pct           offensive rebounds / rebounds of missed field goals on half-court plays (team
                          rebounds included)
    putback_pts_per_play  points on putback plays / putback plays

Reading each game is scripts/ingest/pbp_events.py (split_game), the one reader for every number we take
from the play-by-play.

Checks (collect, report, then raise once): every saved game splits into two teams; with 30 or more games,
each value and the shares of half-court and transition plays in a normal range.

Output:
    assets/data/raw/{season}/{season_type_slug}/pbp_league_averages.json
    reports/nba_pbp_league_averages_{season}_{season_type_slug}.json

Usage:
    .venv/Scripts/python.exe scripts/ingest/nba_pbp_league_averages.py --season 2024-25 --season-type "Regular Season"
"""

import argparse
import glob
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.ingest.pbp_events import split_game  # noqa: E402

TRANSITION_SECONDS = 7.0      # first attempt this soon after the ball changed hands: transition
PUTBACK_SECONDS = 6.0         # first attempt this soon after the missed shot (player rebound): putback
HEAVE_SECONDS = 4.0           # possessions starting with this little left in quarters 1-3 are left out
GARBAGE_LEADS = ((540.0, 25), (360.0, 20), (0.0, 10))   # 4th quarter: (seconds left above, lead)
GARBAGE_MAX_STARTERS = 2      # starters on the floor between both teams, at most
TRANSITION_STARTS = {"steal", "dead_tov", "def_reb", "made_fg", "ft"}
STAT_KEYS = ["games_not_split", "subs", "subs_unmatched", "short_lineups", "short_after_carry", "long_lineups"]
SUMS = ["plays", "possessions", "garbage_plays", "heave_plays", "hc_plays", "hc_points", "hc_oreb", "hc_dreb",
        "pb_plays", "pb_points", "tr_plays", "tr_possessions", "tr_points"]

# Checks (only with MIN_GAMES_CHECKED games or more: a few games are too few)
MIN_GAMES_CHECKED = 30
MIN_GAMES_SPLIT = 0.995
RANGES = {"hc_pts_per_play": (0.75, 1.15), "hc_oreb_pct": (0.18, 0.40), "putback_pts_per_play": (0.85, 1.35),
          "hc_share": (0.70, 0.88), "tr_share_of_possessions": (0.08, 0.22)}


class PbpLeagueAveragesError(RuntimeError):
    pass


def garbage_lead(sec: float) -> int:
    for above, lead in GARBAGE_LEADS:
        if sec > above:
            return lead
    return GARBAGE_LEADS[-1][1]


def game_sums(job: tuple) -> dict | None:
    """One game's plays, sorted into half court, transition and putbacks, as sums."""
    path, roster = job
    a = pd.read_csv(path, dtype={"game_id": str})
    if len(a) == 0:
        return None
    stats = {k: 0 for k in STAT_KEYS}
    r = split_game(a, roster, stats, tables=True)
    if r is None or len(r["possessions"]) == 0:
        return None
    ev, po = r["events"].reset_index(drop=True), r["possessions"]
    teams = sorted(set(po["team_id"]) | set(po["opp_id"]))
    kind = ev["kind"].to_numpy()
    tid = ev["team_id"].to_numpy()
    pid = ev["player_id"].to_numpy()
    sec = ev["sec"].to_numpy()
    made = ev["made"].to_numpy()
    pts = ev["points"].fillna(0).to_numpy()
    ft_special = ev["ft_special"].fillna(False).to_numpy(dtype=bool)
    poss_of = ev["poss_id"].to_numpy(dtype="float64", na_value=np.nan)
    oreb = ev["offensive_rebound"].to_numpy(dtype="float64", na_value=np.nan)
    reb_row = ev["rebound_row"].to_numpy(dtype="float64", na_value=np.nan)
    stolen = ev["stolen_by"].notna().to_numpy()
    miss_of = {int(x): i for i, x in enumerate(reb_row) if not np.isnan(x)}   # rebound row -> its missed shot
    score = {t: np.concatenate([[0], np.cumsum(np.where(tid == t, pts, 0))[:-1]]) for t in teams}
    first = po.iloc[0]   # the game's starters: the ten on the floor for its first possession
    starters = {int(first["team_id"]): {first[f"off{i}"] for i in range(1, 6)},
                int(first["opp_id"]): {first[f"def{i}"] for i in range(1, 6)}}

    s = dict.fromkeys(SUMS, 0)
    in_garbage = False
    ends = po["end_row"].to_numpy()
    for k, p in enumerate(po.itertuples(index=False)):
        t, o = int(p.team_id), int(p.opp_id)
        lo, hi = (int(ends[k - 1]) + 1 if k else 0), int(p.end_row)
        idx = np.arange(lo, hi + 1)
        idx = idx[poss_of[idx] == p.poss_id]
        if len(idx) == 0:
            continue
        # how the possession started, and the moment it is timed from
        if k == 0 or po["period"].iat[k - 1] != p.period:
            start = "period_start"
        elif po["end_how"].iat[k - 1] == "turnover":
            start = "steal" if stolen[int(ends[k - 1])] else "dead_tov"
        else:
            start = po["end_how"].iat[k - 1]
        start_ref = p.start_s
        if start == "def_reb" and int(ends[k - 1]) in miss_of:
            start_ref = sec[miss_of[int(ends[k - 1])]]
        heave = p.period <= 3 and p.start_s <= HEAVE_SECONDS
        lineup = [getattr(p, f"off{i}") for i in range(1, 6)] + [getattr(p, f"def{i}") for i in range(1, 6)]
        n_starters = (sum(x in starters.get(t, set()) for x in lineup[:5])
                      + sum(x in starters.get(o, set()) for x in lineup[5:]))
        # plays: split at the offence's offensive rebounds
        cut = [i for i in idx if kind[i] == "rebound" and tid[i] == t and oreb[i] == 1]
        bounds = [(int(idx[0]), None)] + [(int(i), int(i)) for i in cut]
        prev_ctx = None
        counted_poss = False
        for j, (b, reb) in enumerate(bounds):
            e = bounds[j + 1][0] - 1 if j + 1 < len(bounds) else int(idx[-1])
            seg = idx[(idx >= b) & (idx <= e)]
            if reb is not None:
                seg = seg[seg > b]   # the rebound itself starts the play
            mine = seg[tid[seg] == t]
            att = mine[(kind[mine] == "shot") | (kind[mine] == "heave") | (kind[mine] == "turnover")
                       | ((kind[mine] == "free_throw") & ~ft_special[mine])]
            if len(att) == 0:
                continue
            ref = start_ref if reb is None else (sec[miss_of[reb]] if reb in miss_of else sec[reb])
            quick = ref - sec[att[0]]
            if reb is None:
                ctx = "tr" if (start in TRANSITION_STARTS and quick <= TRANSITION_SECONDS) else "hc"
            elif pid[reb] > 0 and quick <= PUTBACK_SECONDS:
                ctx = "tr" if prev_ctx == "tr" else "pb"
            else:
                ctx = "hc"
            prev_ctx = ctx
            # garbage time, in the order of play
            if p.period == 4:
                r0 = b
                big = abs(score[t][r0] - score[o][r0]) >= garbage_lead(sec[r0] if reb is not None else p.start_s)
                in_garbage = big and (in_garbage or n_starters <= GARBAGE_MAX_STARTERS)
            else:
                in_garbage = False
            if heave:
                s["heave_plays"] += 1
                continue
            if in_garbage:
                s["garbage_plays"] += 1
                continue
            s["plays"] += 1
            if not counted_poss:
                s["possessions"] += 1
                counted_poss = True
            p_pts = int(pts[mine].sum())
            if ctx == "hc":
                misses = mine[(kind[mine] == "shot") & ~made[mine]]
                rr = reb_row[misses]
                rr = rr[~np.isnan(rr)].astype(int)
                s["hc_plays"] += 1
                s["hc_points"] += p_pts
                s["hc_oreb"] += int((oreb[rr] == 1).sum())
                s["hc_dreb"] += int((oreb[rr] == 0).sum())
            elif ctx == "pb":
                s["pb_plays"] += 1
                s["pb_points"] += p_pts
            else:
                s["tr_plays"] += 1
                s["tr_points"] += p_pts
                s["tr_possessions"] += int(reb is None)
    s["stats"] = stats
    return s


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    args = parser.parse_args()

    season, season_type = args.season, args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug)
    games_path = os.path.join(raw_dir, "nba_games.parquet")
    log_path = os.path.join(raw_dir, "nba_player_game_log.parquet")
    out_path = os.path.join(raw_dir, "pbp_league_averages.json")
    report_path = os.path.join(REPO_ROOT, "reports", f"nba_pbp_league_averages_{season}_{season_type_slug}.json")
    for path, step in ((games_path, "nba_pbp_shots.py"), (log_path, "nba_pbp_possessions.py")):
        if not os.path.exists(path):
            raise FileNotFoundError(f"Missing REQUIRED raw file: {path}. Run {step} first.")

    t0 = time.time()
    games = pd.read_parquet(games_path)
    files = {os.path.basename(f)[:-4].zfill(10): f for f in glob.glob(os.path.join(raw_dir, "pbp_games", "*.csv"))}
    have = [g for g in games["game_id"].astype(str).str.zfill(10) if g in files]
    gl = pd.read_parquet(log_path)
    gl["GAME_ID"] = gl["GAME_ID"].astype(str).str.zfill(10)
    roster: dict[str, dict[int, list[tuple[int, str]]]] = {}
    for r in gl[["GAME_ID", "TEAM_ID", "PLAYER_ID", "PLAYER_NAME"]].itertuples(index=False):
        roster.setdefault(r.GAME_ID, {}).setdefault(int(r.TEAM_ID), []).append((int(r.PLAYER_ID), r.PLAYER_NAME))
    print(f"[INFO] {season} {season_type}: {len(have)} of {len(games)} games saved; counting plays", flush=True)

    tot = dict.fromkeys(SUMS, 0)
    stats = dict.fromkeys(STAT_KEYS, 0)
    split = 0
    jobs = [(files[g], roster.get(g, {})) for g in have]
    workers = max(1, min(8, (os.cpu_count() or 2) - 2))
    with ProcessPoolExecutor(max_workers=workers) as pool:
        for res in pool.map(game_sums, jobs, chunksize=8):
            if res is None:
                continue
            split += 1
            for k in SUMS:
                tot[k] += res[k]
            for k in STAT_KEYS:
                stats[k] += res["stats"][k]

    def ratio(a: str, b: str) -> float:
        return float(tot[a] / tot[b]) if tot[b] else float("nan")

    values = {
        "hc_pts_per_play": ratio("hc_points", "hc_plays"),
        "hc_oreb_pct": float(tot["hc_oreb"] / (tot["hc_oreb"] + tot["hc_dreb"])) if tot["hc_oreb"] + tot["hc_dreb"] else float("nan"),
        "putback_pts_per_play": ratio("pb_points", "pb_plays"),
    }
    shares = {
        "hc_share": ratio("hc_plays", "plays"),
        "tr_share_of_possessions": ratio("tr_possessions", "possessions"),
        "tr_pts_per_play": ratio("tr_points", "tr_plays"),
        "putbacks_per_hc_miss": float(tot["pb_plays"] / (tot["hc_oreb"] + tot["hc_dreb"])) if tot["hc_oreb"] + tot["hc_dreb"] else float("nan"),
        "garbage_share": float(tot["garbage_plays"] / (tot["plays"] + tot["garbage_plays"])) if tot["plays"] else float("nan"),
    }

    # ── Validation (collect, report, then raise once) ─────────────────────────
    problems: list[str] = []
    if not have:
        problems.append("No saved games.")
    elif split / len(have) < MIN_GAMES_SPLIT:
        problems.append(f"{split} of {len(have)} saved games split into possessions (< {MIN_GAMES_SPLIT:.1%}).")
    if split >= MIN_GAMES_CHECKED:
        for k, (lo, hi) in RANGES.items():
            v = values.get(k, shares.get(k))
            if not (lo <= v <= hi):
                problems.append(f"{k} {v:.4f} outside [{lo}, {hi}].")

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "season": season, "season_type": season_type, "ok": not problems,
        "games": int(len(games)), "games_saved": int(len(have)), "games_split": int(split),
        "values": {k: round(v, 6) for k, v in values.items()},
        "turnover_charge": round(values["hc_oreb_pct"] * values["putback_pts_per_play"], 6),
        "shares": {k: round(v, 6) for k, v in shares.items()},
        "counts": {k: int(v) for k, v in tot.items()},
        **{k: int(v) for k, v in stats.items()},
        "seconds": round(time.time() - t0, 1),
        "problems": problems, "output": out_path.replace("\\", "/"),
    }
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    os.replace(report_path + ".tmp", report_path)

    if problems:
        raise PbpLeagueAveragesError(f"{season} {season_type}: " + " | ".join(problems))
    payload = {"generated_at_utc": report["generated_at_utc"], "season": season, "season_type": season_type,
               "source": "NBA.com play-by-play (scripts/ingest/nba_pbp_league_averages.py)",
               "games": int(split), "values": values}
    with open(out_path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(out_path + ".tmp", out_path)
    print(f"[OK]   {season} {season_type}: {split} games; half court {values['hc_pts_per_play']:.3f} points per play, "
          f"offensive rebounds {values['hc_oreb_pct']:.1%}, putbacks {values['putback_pts_per_play']:.3f} points per play "
          f"(turnover charge {report['turnover_charge']:.3f}); half court {shares['hc_share']:.1%} of plays, "
          f"transition {shares['tr_share_of_possessions']:.1%} of possessions ({report['seconds']:.0f}s)")
    print(f"[OK]   Written: {out_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
