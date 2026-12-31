import argparse
import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import build_config, NONPASS_TOV_SHARE, potential_ast_factor
import scripts.calculate.passer_share_model as psm
import scripts.calculate.passing_split as psplit
import scripts.calculate.receiver_tovs as rtov
import scripts.calculate.volume_baseline as vb
import scripts.stage.fill_playtypes as fpt
import scripts.calculate.onball_volume as ov
import scripts.calculate.title_baseline as tb
import scripts.calculate.shot_quality as sq
import scripts.calculate.passer_shooter_split as pss
import scripts.calculate.shot_zones as sz

# ── Playtype definitions ──────────────────────────────────────────────────────
# 10 non-Transition playtypes processed in Phase 1.
# slug:     matches the nba_pt_{slug}__ column prefix in the staging parquet.
# name:     human-readable label from the spec and final CSV output.
# category: grouping used in Phase 6 assembly.

PLAYTYPES = [
    {"slug": "iso",           "name": "ISO",         "category": "on_ball"},
    {"slug": "prballhandler", "name": "PNRBH",       "category": "on_ball"},
    {"slug": "postup",        "name": "Post-Up",      "category": "on_ball"},
    {"slug": "misc",          "name": "Misc",         "category": "on_ball"},
    {"slug": "prrollman",     "name": "Roll and Pop", "category": "crash and space"},
    {"slug": "handoff",       "name": "Handoff",      "category": "space"},
    {"slug": "spotup",        "name": "Spot-Up",      "category": "space"},
    {"slug": "offscreen",     "name": "Off-Screen",   "category": "space"},
    {"slug": "cut",           "name": "Open Rim",     "category": "crash"},
    {"slug": "offrebound",    "name": "Putbacks",     "category": "crash"},
]

TRANSITION_SLUG = "transition"

# rORTG is left blank when a player has fewer plays than this in a context. His rPC there still counts
# plays he ran below expected, so with a sliver of plays (a filled play type can leave 1e-90) rPC per 100
# plays runs to absurd values, and with 1-4 plays it swings by hundreds.
MIN_PLAYS_RORTG = 10.0

# eFG% and catch-and-shoot share in a zone, and TS%, are left blank when a player has fewer shots than this
# (attempts in the zone, estimated or real; FGA + 0.44 x FTA for TS%): with 1-4 shots they swing from 0 to 150.
MIN_SHOTS = 5.0


# ── Playoffs (docs/playoffs_plan.md) ──────────────────────────────────────────
# A playoff year reuses some of the same season's regular-season values, per player, which the
# regular-season build writes to staging: his split of turnovers, his share of assisted points within
# one dribble, his padded PPPA, his shot-quality estimate and his passer and shooter parts of shot
# quality, plus the season's LG_AVG_PPPA, TR_PPP_RATIO and league shot quality.

def teams_played_for(raw_dir: str) -> pd.Series:
    """
    The teams each player played for, by PLAYER_ID, in the order of his last game with each and joined
    by a slash ("CHI/SAC"; one team: "LAL"), from NBA.com's game log. The last is his latest team, the
    one shown for him: NBA.com's season totals can give a team he joined after the season (Desmond Bane,
    2024-25: Orlando, though he played every game for Memphis). The last game, not the first, because
    a player can go back to an earlier team (Elfrid Payton, 2024-25: New Orleans, Charlotte, New Orleans).
    """
    g = pd.read_parquet(os.path.join(raw_dir, "nba_player_team_games.parquet"))
    g = g[g["GP"] > 0]
    log = pd.read_parquet(os.path.join(raw_dir, "nba_player_game_log.parquet"),
                          columns=["GAME_ID", "TEAM_ID", "PLAYER_ID"])
    games = pd.read_parquet(os.path.join(raw_dir, "nba_games.parquet"), columns=["game_id", "game_date"])
    dates = games.set_index(games["game_id"].astype(str).str.zfill(10))["game_date"].astype(str)
    log["date"] = log["GAME_ID"].astype(str).str.zfill(10).map(dates)
    last = log.groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)["date"].max()
    g = g.merge(last, on=["PLAYER_ID", "TEAM_ID"], how="left")
    g["date"] = g["date"].fillna(g["FIRST_GAME_DATE"].astype(str))
    g = g.sort_values(["PLAYER_ID", "date", "FIRST_GAME_DATE", "GP"])
    return g.groupby("PLAYER_ID")["TEAM_ABBREVIATION"].agg("/".join)


def rates_path(season: str) -> str:
    return os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular__rates.parquet")


def write_regular_rates(season: str, df: pd.DataFrame, pt3a: pd.DataFrame, agg3a: dict, tr_agg: dict,
                        shot_q: tuple[pd.Series, float] | None, sq_split: dict | None) -> str:
    """Per-player regular-season values the same season's playoffs reuse (one row per PLAYER_ID)."""
    st = df.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    pid = st["PLAYER_ID"].astype("int64")
    out = pd.DataFrame({"PLAYER_ID": pid.to_numpy(),
                        "scoring_share_of_tov": st["ScoringShareOfTOV"].to_numpy()})
    p3 = pt3a.assign(PLAYER_ID=pt3a["PLAYER_ID"].astype("int64")).set_index("PLAYER_ID")
    out["ast_pts_share"] = out["PLAYER_ID"].map(p3["ast_pts_share"])
    out["pppa_padded"] = out["PLAYER_ID"].map(p3["pppa_padded"].where(p3["playmaking_plays_ex_tov"] > 0))
    out["sq_estimate"] = out["PLAYER_ID"].map(shot_q[0]) if shot_q is not None else np.nan
    out["passer_part"] = out["PLAYER_ID"].map(sq_split["passer_part"]) if sq_split is not None else np.nan
    out["shooter_part"] = out["PLAYER_ID"].map(sq_split["shooter_part"]) if sq_split is not None else np.nan
    out["LG_AVG_PPPA"] = agg3a["LG_AVG_PPPA"]
    out["TR_PPP_RATIO"] = tr_agg["TR_PPP_RATIO"]
    out["CN_PPP_RATIO"] = agg3a["CN_PPP_RATIO"]
    # shares of his completed passes (the playoffs split his playoff completed passes the same way)
    comp = {k: (p3[f"est_{k}_pm_plays"] - p3[f"{k}_playmaking_tovs"].fillna(0.0)
                - p3[f"{k}_receiver_tovs"].fillna(0.0)).clip(lower=0.0) for k in ("ob", "tr", "cn")}
    tot = (comp["ob"] + comp["tr"] + comp["cn"])
    tot = tot.where(tot > 0)
    for c, k in (("onball", "ob"), ("transition", "tr"), ("connective", "cn")):
        out[f"share_{c}"] = out["PLAYER_ID"].map(comp[k] / tot)
    out["SQ_LEAGUE"] = shot_q[1] if shot_q is not None else np.nan
    path = rates_path(season)
    tmp = path + ".tmp"
    out.to_parquet(tmp, index=False)
    os.replace(tmp, path)
    return path


def load_regular_rates(season: str) -> pd.DataFrame:
    path = rates_path(season)
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing {path}. Build the regular season before its playoffs.")
    return pd.read_parquet(path).set_index("PLAYER_ID")


def opponent_factor(raw_dir: str) -> pd.Series:
    """
    Each player's opponents' regular-season defence, by PLAYER_ID: the average over his playoff games of
    the opponent's points allowed per 100 possessions / the league's, weighted by his minutes
    (scripts/ingest/nba_opponents.py). Above 1: weaker defences than average.
    """
    opp = pd.read_parquet(os.path.join(raw_dir, "nba_player_opponents.parquet"))
    d = pd.read_parquet(os.path.join(raw_dir, "nba_opponent_defense.parquet")).set_index("TEAM")
    lg = (d["DEF_RATING"] * d["POSS"]).sum() / d["POSS"].sum()
    opp = opp[opp["MIN"] > 0]
    f = opp["OPP"].map(d["DEF_RATING"] / lg)
    return (f * opp["MIN"]).groupby(opp["PLAYER_ID"]).sum() / opp["MIN"].groupby(opp["PLAYER_ID"]).sum()


def opp_scale(ids: pd.Series, plays: pd.Series, cfg: dict) -> np.ndarray:
    """
    Opponent adjustment for one category's baseline (playoffs only; 1 otherwise): each player's opponent
    factor ÷ the typical playoff player's (play-weighted over the category). The adjustment moves players
    against each other and leaves the category's league total, which nets to zero, unchanged.

    docs/playoffs_plan.md describes the same baseline in two steps from the regular-season average:
        RS avg × (playoff avg ÷ (RS avg × typical factor)) × his factor
            = playoff avg × his factor ÷ typical factor
    The first step is the playoffs in general, the second his opponents against the league's. The
    regular-season average cancels, so the code starts from the playoff average and never needs it.
    """
    f_all = cfg.get("OPP_FACTOR")
    if f_all is None:
        return np.ones(len(ids))
    f = ids.astype("int64").map(f_all).fillna(1.0).to_numpy(float)
    w = plays.fillna(0.0).clip(lower=0.0).to_numpy(float)
    return f * (w.sum() / (w * f).sum()) if (w * f).sum() > 0 else f


# ── ScoringShareOfTOV ─────────────────────────────────────────────────────────

def compute_scoring_share_of_tov(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add ScoringShareOfTOV column to the staging DataFrame.

    Formula:
        ScoringShareOfTOV = (Turnovers - BadPassTurnovers - BadPassOutOfBoundsTurnovers)
                            / Turnovers

    Bad-pass turnovers are attributed to playmaking (the player was trying to pass).
    The remainder are attributed to scoring plays (charges, travels on drives, etc.).

    Edge cases:
        Turnovers == 0 → 0.0  (no turnovers means no scoring turnovers)
        Player with no play-by-play possessions (NaN) → 0.0  (warned, then defaulted)
    """
    df = df.copy()

    tov      = df["pbp__Turnovers"]
    # Bad passes: NaN means none
    bad_pass = df["pbp__BadPassTurnovers"].fillna(0.0)
    bad_oob  = df["pbp__BadPassOutOfBoundsTurnovers"].fillna(0.0)

    # Warn only for players with no play-by-play counts (tov itself is null).
    n_missing = int(tov.isna().sum())
    if n_missing > 0:
        print(f"[WARN] ScoringShareOfTOV: {n_missing} players missing play-by-play turnovers — defaulting to 0.0")

    ratio = (tov - bad_pass - bad_oob) / tov
    df["ScoringShareOfTOV"] = ratio.where(tov > 0, 0.0).fillna(0.0)

    return split_hc_scoring_tovs(df)


def split_hc_scoring_tovs(df: pd.DataFrame) -> pd.DataFrame:
    """
    Spread each player's half-court non-pass turnovers over his half-court play types.

    NBA.com files a play by how the possession started for him, so its play-type turnovers
    include bad passes (a bad pass after catching a handoff is a handoff turnover). We know his
    bad passes in total (play-by-play), not by play type.

        T[t]  = his turnovers in each of the 10 half-court play types (staging, nba_pt_*__TOV)
        total = ScoringShareOfTOV * SUM(T)                his half-court non-pass turnovers
        scoring_tovs[t] = total * NONPASS_TOV_SHARE[t] * T[t] / SUM(NONPASS_TOV_SHARE * T),
                          capped at T[t] (the excess goes to his other play types in the same
                          proportions). Kept as decimals: this splits an estimate, so it isn't
                          rounded (docs/filling_every_cell_plan.md, 1e).

    Adds columns hc_scoring_tovs__{slug}, used by phase1a_playtype.
    """
    slugs = [p["slug"] for p in PLAYTYPES]
    T = pd.DataFrame(
        {s: df[f"nba_pt_{s}__TOV"] for s in slugs},
        index=df.index,
    ).fillna(0.0).to_numpy()
    total = df["ScoringShareOfTOV"].to_numpy() * T.sum(axis=1)
    weight = T * np.array([NONPASS_TOV_SHARE[s] for s in slugs])

    alloc = np.zeros_like(T)
    left = total.copy()
    for _ in range(len(slugs)):
        room = T - alloc
        w = np.where(room > 0, weight, 0.0)
        wsum = w.sum(axis=1)
        # No weight left (shares of zero): spread by room left instead
        w = np.where((wsum <= 0)[:, None], room, w)
        wsum = w.sum(axis=1)
        add = np.where(wsum[:, None] > 0, left[:, None] * w / np.where(wsum > 0, wsum, 1.0)[:, None], 0.0)
        add = np.minimum(add, room)
        alloc += add
        left = total - alloc.sum(axis=1)
        if (left <= 1e-9).all():
            break

    df = df.copy()
    for j, s in enumerate(slugs):
        df[f"hc_scoring_tovs__{s}"] = alloc[:, j]
    return df


# ── Phase 1a ─────────────────────────────────────────────────────────────────

def phase1a_playtype(df: pd.DataFrame, slug: str) -> pd.DataFrame:
    """
    Phase 1a for one non-Transition playtype.

    Computes per-player, for every player with plays in staging (NBA.com's rows, kept or filled:
    scripts/stage/fill_playtypes.py):
        tov_total     = his turnovers in this play type (nba_pt_{slug}__TOV)
        scoring_tovs  = hc_scoring_tovs__{slug}   (split_hc_scoring_tovs)
        scoring_plays = POSS - tov_total + scoring_tovs
        listed        = NBA.com listed the row (today or an earlier day), not filled

    This is Phase 1a only — xTOVs, TOV penalty, and PAB are deferred to Phase 1b,
    which runs after Lg Avg On-ball TOV rate is available from Phase 3a.

    Args:
        df:   Staging DataFrame with ScoringShareOfTOV already added.
        slug: Playtype slug, e.g. "iso" or "prballhandler".

    Returns:
        DataFrame with columns:
            PLAYER_ID, Player, poss, pts, tov_total, scoring_tovs, scoring_plays, listed
        Only rows where POSS is not null.
    """
    poss_col = f"nba_pt_{slug}__POSS"
    pts_col  = f"nba_pt_{slug}__PTS"
    tov_col  = f"nba_pt_{slug}__TOV"

    mask = df[poss_col].notna()
    sc_col   = f"hc_scoring_tovs__{slug}"
    sub  = df.loc[mask, ["PLAYER_ID", "Player", poss_col, pts_col, tov_col, sc_col]].copy()

    sub["tov_total"]    = sub[tov_col].astype(float)
    sub["listed"]       = df.loc[mask, f"nba_pt_{slug}__LISTED"].fillna(False).astype(bool).to_numpy()
    sub["scoring_tovs"] = sub[sc_col]
    sub["scoring_plays"] = sub[poss_col] - sub["tov_total"] + sub["scoring_tovs"]

    return (
        sub
        .rename(columns={poss_col: "poss", pts_col: "pts"})
        .drop(columns=[tov_col, sc_col])
        .reset_index(drop=True)
    )


# ── Phase 1b ─────────────────────────────────────────────────────────────────

def phase1b_playtype(
    pt1a: pd.DataFrame,
    ob: dict,
    cfg: dict,
    share: float | None = None,
    expected: pd.Series | None = None,
    sq_adj: pd.Series | None = None,
) -> pd.DataFrame:
    """
    Phase 1b for one non-Transition playtype.

    Completes per-player scoring columns. All averages and turnover rates are per scoring play
    (bad-pass turnovers count as passing plays), and values are compared after the turnover
    penalty (TOV_PENALTY per turnover).

    Per-playtype tab aggregates:
        tab_avg_scoring_ppp = SUM(pts) / SUM(scoring_plays)
        tab_tov_rate        = SUM(scoring_tovs) / SUM(scoring_plays)

    Per-player, with n = scoring_plays:
        Off-ball play types and putbacks (share and expected given), with E = expected plays for his
        position (volume_baseline.py) and extra = share * (n - E), the plays above or below E due
        to him. Each extra play is valued as the on-ball play it displaced:
            baseline_pts  = (n - extra) * tab_avg_scoring_ppp + extra * OB_AVG_PPP
            xTOVs         = (n - extra) * tab_tov_rate        + extra * OB_TOV_RATE
            volume_credit = share * (tab net - OB_NET_PPP) * (n - E),
                            net = average + TOV_PENALTY * turnover rate
        On-ball play types (share not given): the on-ball average for every play:
            baseline_pts  = n * OB_AVG_PPP
            xTOVs         = n * OB_TOV_RATE
        From XFG_FIRST_SEASON on, baseline_pts also adds sq_adj: the quality of the shots his passers
        set up for him in this play type (passer_shooter_split.py), so he isn't credited with it.
        scoring_ppp_baseline = baseline_pts / n   (tab_avg_scoring_ppp when n = 0)
        tov_penalty          = (scoring_tovs - xTOVs) * TOV_PENALTY
        pab                  = pts + tov_penalty - baseline_pts

    Args:
        pt1a:     Phase 1a output for this playtype.
        ob:       On-ball averages (onball_averages): OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP.
        cfg:      Config dict (needs TOV_PENALTY).
        share:    Player's share of volume for this play type (config VOLUME_SHARE).
                  Given together with expected.
        expected: Expected plays by PLAYER_ID (volume_baseline.expected_plays).

    Returns:
        pt1a DataFrame with added columns:
            tab_avg_scoring_ppp, tab_tov_rate, scoring_ppp_baseline, xTOVs, tov_penalty, pab,
            and with share: expected_plays, volume_credit
    """
    df = pt1a.copy()
    pen = cfg["TOV_PENALTY"]

    tab_avg_scoring_ppp = df["pts"].sum() / df["scoring_plays"].sum()
    tab_tov_rate        = df["scoring_tovs"].sum() / df["scoring_plays"].sum()
    df["tab_avg_scoring_ppp"] = tab_avg_scoring_ppp
    df["tab_tov_rate"]        = tab_tov_rate
    n = df["scoring_plays"]

    if share is not None:
        df["expected_plays"] = df["PLAYER_ID"].astype("int64").map(expected).fillna(0.0).to_numpy()
        extra = share * (n - df["expected_plays"])
        baseline_pts = (n - extra) * tab_avg_scoring_ppp + extra * ob["OB_AVG_PPP"]
        df["xTOVs"]  = (n - extra) * tab_tov_rate + extra * ob["OB_TOV_RATE"]
        tab_net = tab_avg_scoring_ppp + pen * tab_tov_rate
        df["volume_credit"] = extra * (tab_net - ob["OB_NET_PPP"])
    else:
        baseline_pts = n * ob["OB_AVG_PPP"]
        df["xTOVs"]  = n * ob["OB_TOV_RATE"]
    baseline_pts = baseline_pts * opp_scale(df["PLAYER_ID"], n, cfg)   # playoffs: his opponents

    df["sq_adj"] = 0.0
    if sq_adj is not None:
        # One row per player gets the change (zero-play rows only if he has no real row)
        pid = df["PLAYER_ID"].astype("int64")
        first = ~pid.duplicated()
        df.loc[first, "sq_adj"] = pid[first].map(sq_adj).fillna(0.0).to_numpy()
        baseline_pts = baseline_pts + df["sq_adj"]

    df["scoring_ppp_baseline"] = (baseline_pts / n.where(n > 0)).fillna(tab_avg_scoring_ppp)
    df["tov_penalty"] = (df["scoring_tovs"] - df["xTOVs"]) * pen
    df["pab"]         = df["pts"] + df["tov_penalty"] - baseline_pts

    return df


# ── Phase 2 ───────────────────────────────────────────────────────────────────

def phase2_transition(df: pd.DataFrame, cfg: dict) -> tuple[pd.DataFrame, dict]:
    """
    Phase 2: Transition Scoring + tab-level aggregates.

    Per-player (same TOV structure as Phase 1a):
        tov_total                  = his transition turnovers (nba_pt_transition__TOV)
        scoring_tovs               = tov_total * ScoringShareOfTOV   (not rounded: an estimate)
        transition_playmaking_tovs = tov_total - scoring_tovs
        poss_played                = pbp__OffPoss  (total offensive possessions)
        scoring_plays              = POSS - tov_total + scoring_tovs

    Tab-level aggregates (returned separately for use in Phase 3a):
        TR_AVG_PPP          = SUM(pts) / SUM(poss)
        TR_OVERALL_TOV_RATE = SUM(tov_total) / SUM(poss)
        TR_AVG_PLAYS        = mean(scoring_plays)
        TR_PPP_RATIO        = TR_AVG_PPP / LG_HC_PPP

    Args:
        df:  Staging DataFrame with ScoringShareOfTOV already added.
        cfg: Config dict (needs LG_HC_PPP).

    Returns:
        (player_df, aggregates_dict)
        player_df has columns:
            PLAYER_ID, Player, poss, pts, poss_played,
            tov_total, scoring_tovs, transition_playmaking_tovs, scoring_plays
        aggregates_dict keys: TR_AVG_PPP, TR_OVERALL_TOV_RATE, TR_AVG_PLAYS, TR_PPP_RATIO
    """
    slug     = TRANSITION_SLUG
    poss_col = f"nba_pt_{slug}__POSS"
    pts_col  = f"nba_pt_{slug}__PTS"
    tov_col  = f"nba_pt_{slug}__TOV"

    mask = df[poss_col].notna()
    sub  = df.loc[mask, [
        "PLAYER_ID", "Player", poss_col, pts_col, tov_col,
        "ScoringShareOfTOV", "pbp__OffPoss",
    ]].copy()

    sub["tov_total"]    = sub[tov_col].astype(float)
    sub["scoring_tovs"] = sub["tov_total"] * sub["ScoringShareOfTOV"]
    sub["transition_playmaking_tovs"] = sub["tov_total"] - sub["scoring_tovs"]
    sub["scoring_plays"] = sub[poss_col] - sub["tov_total"] + sub["scoring_tovs"]

    player_df = (
        sub
        .rename(columns={poss_col: "poss", pts_col: "pts", "pbp__OffPoss": "poss_played"})
        .drop(columns=[tov_col, "ScoringShareOfTOV"])
        .reset_index(drop=True)
    )

    tr_avg_ppp          = player_df["pts"].sum()       / player_df["poss"].sum()
    tr_overall_tov_rate = player_df["tov_total"].sum() / player_df["poss"].sum()
    tr_avg_plays        = (100 * player_df["scoring_plays"] / player_df["poss_played"]).mean()
    tr_ppp_ratio        = tr_avg_ppp / cfg["LG_HC_PPP"]

    aggregates = {
        "TR_AVG_PPP":          tr_avg_ppp,
        "TR_OVERALL_TOV_RATE": tr_overall_tov_rate,
        "TR_AVG_PLAYS":        tr_avg_plays,
        "TR_PPP_RATIO":        tr_ppp_ratio,
    }

    return player_df, aggregates


# ── Phase 3a ─────────────────────────────────────────────────────────────────

# Slugs that contribute to OBS (on-ball scoring) and HC scoring plays
_OBS_SLUGS = ["iso", "prballhandler", "postup"]
_HC_EXTRA_SLUGS = ["spotup", "handoff", "cut", "offscreen", "offrebound", "misc"]
# Note: "prrollman" (Roll & Pop) is excluded from HC scoring plays per spec.


def _sum_scoring_plays(pt1a: dict[str, pd.DataFrame], slugs: list[str]) -> pd.Series:
    """
    Return a Series indexed by PLAYER_ID with the sum of scoring_plays across
    the given slugs. Players absent from a slug are treated as 0.
    """
    frames = [
        pt1a[s].set_index("PLAYER_ID")["scoring_plays"].rename(s)
        for s in slugs
        if s in pt1a
    ]
    if not frames:
        return pd.Series(dtype=float)
    combined = pd.concat(frames, axis=1).fillna(0.0)
    return combined.sum(axis=1)


def ft_assists(passing: pd.DataFrame) -> pd.Series:
    """NBA.com free-throw assists: passes to a teammate fouled on a missed shot within one dribble. Before
    camera tracking, the estimated fouled passes (early__FOULED, scripts/stage/early_passing.py)."""
    if "early__FOULED" in passing:
        return passing["early__FOULED"].fillna(0.0).clip(lower=0.0)
    return (passing["nba_pass__AST_ADJ"] - passing["nba_pass__AST"]
            - passing["nba_pass__SECONDARY_AST"]).fillna(0.0).clip(lower=0.0)


def ft_values(season: str, slug: str) -> dict:
    """League points per shooting-foul trip after a missed shot and per and-one free throw, from the
    season's play-by-play (nba_pbp_ft_values.json); the config defaults if it's missing."""
    path = os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug, "nba_pbp_ft_values.json")
    if not os.path.exists(path):
        print(f"[WARN] Missing {path}; free throws in passing use the default league values")
        return {}
    with open(path, encoding="utf-8") as f:
        v = json.load(f)
    return {k: v[k] for k in ("PTS_PER_FT_TRIP", "PTS_PER_AND1_FT") if v.get(k)}


def made_shot_ast_pts(st: pd.DataFrame, cfg: dict) -> pd.Series:
    """
    His NBA.com assist points on made shots: AST_PTS_CREATED less the free throws it holds, those of his
    free-throw assists at the league's points per trip and, up to AND1_IN_AST_PTS_LAST_SEASON, his made
    and-one free throws (play-by-play). st has one row per player.
    """
    if "early__FOULED" in st:   # before camera tracking: assisted made-shot points from the play-by-play
        return st["pbp_ast__PTS"].fillna(0.0)
    and1_ftm = st["pbp_ast__AND1_FTM"].fillna(0.0) if "pbp_ast__AND1_FTM" in st else 0.0
    and1_in = float(cfg["SEASON"] <= cfg["AND1_IN_AST_PTS_LAST_SEASON"])
    return (st["nba_pass__AST_PTS_CREATED"].fillna(0.0) - ft_assists(st) * cfg["PTS_PER_FT_TRIP"]
            - and1_in * and1_ftm).clip(lower=0.0)


def passing_config(cfg: dict, season: str, pct: float, df_reg: pd.DataFrame | None = None) -> dict:
    """Season, league free-throw values and PCT_AST_PTS_IN_PA restated over made-shot points, into cfg.
    df_reg is the season's regular-season staging (read if not given)."""
    if df_reg is None:
        df_reg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    cfg["SEASON"] = season
    cfg.update(ft_values(season, "regular"))   # the playoffs have too few trips; they use the regular season's
    cfg["PCT_AST_PTS_IN_PA"] = made_shot_pct(pct, df_reg, season, cfg)
    return cfg


def made_shot_pct(pct: float, df_reg: pd.DataFrame, season: str, cfg: dict) -> float:
    """
    PCT_AST_PTS_IN_PA is the league's assisted made-shot points within one dribble over NBA.com's assist
    points, which also hold free throws: those of free-throw assists, and up to AND1_IN_AST_PTS_LAST_SEASON
    the made and-one free throws. Passing points take the free throws out before applying the share,
    so the share is restated over made-shot points (regular season, as PCT_AST_PTS_IN_PA is).
    """
    if season < cfg["TRACKING_FIRST_SEASON"]:   # already over made-shot points (compute_pct_ast_pts.py)
        return pct
    st = df_reg.drop_duplicates("PLAYER_ID")
    total = st["nba_pass__AST_PTS_CREATED"].fillna(0.0).sum()
    v = {**{k: cfg[k] for k in ("PTS_PER_FT_TRIP", "PTS_PER_AND1_FT")}, **ft_values(season, "regular")}
    out = v["PTS_PER_FT_TRIP"] * ft_assists(st).sum()
    if season <= cfg["AND1_IN_AST_PTS_LAST_SEASON"] and "pbp_ast__AND1_FTM" in st:
        out += st["pbp_ast__AND1_FTM"].fillna(0.0).sum()
    return min(pct * total / (total - out), 1.0) if total > out else pct


def ast_pts_within_dribble(df_stg: pd.DataFrame, cfg: dict) -> pd.Series:
    """
    Each passer's share of his assisted points that came on shots within one dribble, by PLAYER_ID.

    NBA.com's potential assists count only passes followed by a shot within one dribble; its assisted
    points count every assist. Each passer's share relative to the league's (his ratio) is predicted from
    where his assisted makes were, how catch-first his shooters are and how much of his passing came on
    the ball (scripts/calculate/passer_share_model.py). From PASSER_DRIBBLE_FIRST_SEASON on, it's also
    measured: the play-by-play describes each shot, and his points within one dribble are counted at an
    average arena (pbp_ast__ADJ_PLAIN_PTS, scripts/stage/passer_dribble.py). The measured ratio is padded
    toward the predicted one:

        ratio  = (his points within one dribble / league share + K x predicted ratio) / (his assisted points + K),
                 K = PASSER_DRIBBLE_PADDING, league share = SUM(points within one dribble) / SUM(points)
        share  = PCT_AST_PTS_IN_PA x ratio, rescaled so the league's assisted points within one dribble
                 stay PCT_AST_PTS_IN_PA of the total, never above 1.

    Before PASSER_DRIBBLE_FIRST_SEASON his ratio is the predicted one. A passer with no assisted makes in
    the play-by-play gets ratio 1; a season without the play-by-play file gets PCT_AST_PTS_IN_PA for all.
    cfg["PREDICTED_RATIO"] (by PLAYER_ID) is used if given; otherwise it's computed for cfg["SEASON"].
    """
    season = cfg.get("SEASON", cfg["PASSER_DRIBBLE_FIRST_SEASON"])
    st = df_stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    pct = cfg["PCT_AST_PTS_IN_PA"]
    if "pbp_ast__PTS" not in st.columns or st["pbp_ast__PTS"].sum() <= 0:
        return pd.Series(pct, index=st.index)
    pred = cfg.get("PREDICTED_RATIO")
    if pred is None:
        pred = psm.predicted_ratio(season)
    pred = pd.Series(pred).reindex(st.index.astype("int64")).fillna(1.0).to_numpy()
    pts = st["pbp_ast__PTS"].fillna(0.0)
    if season < cfg["PASSER_DRIBBLE_FIRST_SEASON"]:
        ratio = pd.Series(pred, index=st.index)
    else:
        plain = st["pbp_ast__ADJ_PLAIN_PTS"].fillna(0.0)
        K = cfg["PASSER_DRIBBLE_PADDING"]
        ratio = (plain / (plain.sum() / pts.sum()) + K * pred) / (pts + K)
    ast = made_shot_ast_pts(st, cfg) if "PTS_PER_FT_TRIP" in cfg else st["nba_pass__AST_PTS_CREATED"].fillna(0.0)
    if ast.sum() > 0:
        ratio = ratio * ast.sum() / (ast * ratio).sum()
    return (pct * ratio).clip(upper=1.0)


def bad_pass_evidence(df_stg: pd.DataFrame) -> pd.DataFrame:
    """
    His bad passes in his play types, by PLAYER_ID: ob = in his isolations, pick-and-rolls and post-ups;
    all = in his half-court play types other than Misc (Misc possessions are unclassified, so their bad
    passes are split like the rest). A play type's bad passes are its turnovers less the non-pass turnovers
    split_hc_scoring_tovs spreads into it (the scoring side's estimate).
    """
    slugs = [p["slug"] for p in PLAYTYPES if p["slug"] != "misc"]
    bad = pd.DataFrame({s: (df_stg[f"nba_pt_{s}__TOV"].fillna(0.0) - df_stg[f"hc_scoring_tovs__{s}"]).clip(lower=0.0)
                        for s in slugs}, index=df_stg.index)
    out = pd.DataFrame({"ob": bad[["iso", "prballhandler", "postup"]].sum(axis=1).to_numpy(),
                        "all": bad.sum(axis=1).to_numpy()}, index=df_stg["PLAYER_ID"].astype("int64").to_numpy())
    return out[~out.index.duplicated()]


def phase3a_passing(
    df_stg: pd.DataFrame,
    pt1a: dict[str, pd.DataFrame],
    pt2: pd.DataFrame,
    cfg: dict,
    shot_quality: tuple[pd.Series, float] | None = None,
) -> tuple[pd.DataFrame, dict]:
    """
    Phase 3a: Passing & Playmaking — through the clamped regression, plus LG_AVG_PPPA and
    padded PPPA.

    Inputs:
        df_stg: Staging DataFrame (with ScoringShareOfTOV already added).
        pt1a:   Dict of Phase 1a DataFrames keyed by playtype slug.
        pt2:    Phase 2 Transition DataFrame (per player).
        cfg:    Config dict.
        shot_quality: (estimate by PLAYER_ID, league value) from shot_quality.py for seasons with
                xFG. Padded PPPA then uses XFG_PADDING_VOLUME plays at the passer's own estimate
                (rescaled so its league average equals LG_AVG_PPPA). None: PADDING_VOLUME plays
                at LG_AVG_PPPA.

    Returns:
        (player_df, aggregates)

        player_df columns (one row per player with any staging data):
            PLAYER_ID, Player,
            playmaking_tovs, hc_playmaking_tovs,
            ft_assist, ast_pts_share, playmaking_plays_ex_tov, playmaking_pts,
            actual_pppa, pppa_target, pppa_padded,
            obs_plays, hc_scoring_plays, tr_scoring_plays,
            total_scoring_plays, total_playmaking_plays,
            est_ob_pm_plays, est_cn_pm_plays, est_tr_pm_plays (each with its receiver turnovers),
            ob_playmaking_tovs, cn_playmaking_tovs, split_counted_frac,
            ob_receiver_tovs, cn_receiver_tovs, tr_receiver_tovs, receiver_tovs

        aggregates keys:
            LG_AVG_PPPA, CN_PPP_RATIO, RECEIVER_TOV_RATE
    """
    # ── Base player list from staging ─────────────────────────────────────────
    base = df_stg[["PLAYER_ID", "Player"]].dropna(subset=["PLAYER_ID"]).copy()
    base = base.drop_duplicates(subset=["PLAYER_ID"]).set_index("PLAYER_ID")

    # ── Playmaking TOVs from PBP ──────────────────────────────────────────────
    pbp = df_stg.set_index("PLAYER_ID")[
        ["pbp__BadPassTurnovers", "pbp__BadPassOutOfBoundsTurnovers"]
    ].fillna(0.0)
    base["playmaking_tovs"] = (
        pbp["pbp__BadPassTurnovers"] + pbp["pbp__BadPassOutOfBoundsTurnovers"]
    )

    # ── Passing columns from NBA.com passing stats ────────────────────────────
    early = cfg["SEASON"] < cfg["TRACKING_FIRST_SEASON"]
    pass_cols = (["early__CHANCES", "early__FOULED"] if early else
                 ["nba_pass__AST_ADJ", "nba_pass__AST", "nba_pass__SECONDARY_AST", "nba_pass__POTENTIAL_AST",
                  "nba_pass__AST_PTS_CREATED"])
    passing = df_stg.set_index("PLAYER_ID")[pass_cols].fillna(0.0)

    base["ft_assist"] = ft_assists(passing)

    # Passes followed by a shooting foul on a missed shot are in NBA.com's potential assists up to the
    # season before FT_AST_PLAYS_FIRST_SEASON; from then on they're added (free throws in passing, spec)
    # NBA.com's potential assists, scaled to one camera era (POTENTIAL_AST_EARLY/LATE in config.py).
    # Before camera tracking: the estimated shots after his passes plus his estimated fouled passes.
    if early:
        base["potential_ast"] = passing["early__CHANCES"]
        base["playmaking_plays_ex_tov"] = base["potential_ast"] + base["ft_assist"]
    else:
        base["potential_ast"] = passing["nba_pass__POTENTIAL_AST"] * potential_ast_factor(cfg["SEASON"], cfg)
        base["playmaking_plays_ex_tov"] = (
            base["potential_ast"]
            + base["ft_assist"] * float(cfg["SEASON"] >= cfg["FT_AST_PLAYS_FIRST_SEASON"])
        )

    # His assisted points within one dribble, to match potential assists
    base["ast_pts_share"] = ast_pts_within_dribble(df_stg, cfg).reindex(base.index).fillna(cfg["PCT_AST_PTS_IN_PA"])
    rs = cfg.get("RS_RATES")
    if rs is not None:   # playoffs: his regular-season share, used as it is
        base["ast_pts_share"] = (base.index.to_series().astype("int64").map(rs["ast_pts_share"])
                                 .fillna(base["ast_pts_share"]).to_numpy())
    # Points: his made shots and and-ones within one dribble, plus his free-throw assists at the league's
    # points per trip. NBA.com's assist points include the free throws of his free-throw assists (taken out
    # at the league's points per trip) and, up to AND1_IN_AST_PTS_LAST_SEASON, his made and-one free throws.
    st = df_stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    and1 = st["pbp_ast__AND1"].reindex(base.index).fillna(0.0) if "pbp_ast__AND1" in st else 0.0
    base["made_shot_ast_pts"] = made_shot_ast_pts(st, cfg).reindex(base.index).fillna(0.0)
    base["playmaking_pts"] = (
        (base["made_shot_ast_pts"] + and1 * cfg["PTS_PER_AND1_FT"]) * base["ast_pts_share"]
        + base["ft_assist"] * (1.0 if early else cfg["FT_AST_CREDIT_SCALE"].get(cfg["SEASON"], 1.0))
        * cfg["PTS_PER_FT_TRIP"]
    )

    # ── Transition values from Phase 2 ────────────────────────────────────────
    tr = pt2.set_index("PLAYER_ID")[
        ["scoring_plays", "tov_total", "transition_playmaking_tovs"]
    ].rename(columns={
        "scoring_plays":               "tr_scoring_plays",
        "tov_total":                   "tr_tov_total",
        "transition_playmaking_tovs":  "tr_playmaking_tovs",
    })
    base = base.join(tr, how="left")
    base[["tr_scoring_plays", "tr_tov_total", "tr_playmaking_tovs"]] = (
        base[["tr_scoring_plays", "tr_tov_total", "tr_playmaking_tovs"]].fillna(0.0)
    )

    # Clip tr_playmaking_tovs so it never exceeds total (data source mismatch can
    # cause NBA.com transition TOVs > play-by-play bad-pass TOVs for a small number
    # of low-volume players).
    base["tr_playmaking_tovs"] = base["tr_playmaking_tovs"].clip(
        upper=base["playmaking_tovs"]
    )
    base["hc_playmaking_tovs"] = base["playmaking_tovs"] - base["tr_playmaking_tovs"]

    # ── OBS and HC scoring plays (from Phase 1a) ──────────────────────────────
    obs_sp  = _sum_scoring_plays(pt1a, _OBS_SLUGS)
    hc_extra_sp = _sum_scoring_plays(pt1a, _HC_EXTRA_SLUGS)

    base["obs_plays"]        = obs_sp.reindex(base.index).fillna(0.0)
    base["hc_scoring_plays"] = base["obs_plays"] + hc_extra_sp.reindex(base.index).fillna(0.0)
    base["tr_scoring_plays"] = base["tr_scoring_plays"]  # already set above
    base["total_scoring_plays"] = base["hc_scoring_plays"] + base["tr_scoring_plays"]

    # ── Total playmaking plays ────────────────────────────────────────────────
    base["total_playmaking_plays"] = (
        base["playmaking_plays_ex_tov"] + base["playmaking_tovs"]
    )

    # ── Three-way split of passing plays (passing_split.py) ──────────────────
    # On-ball (out of his isolation, pick-and-roll and post-ups), transition, and connective (every
    # other half-court pass): Synergy's counts where they exist, three separate predictions where not.
    # The playoffs: Synergy's playoff counts where they exist (to 2021-22), his regular-season shares where not.
    st_idx = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    st_idx.index = st_idx.index.astype("int64")
    tpm = base["total_playmaking_plays"].copy()
    tpm.index = tpm.index.astype("int64")
    tr_t, hc_t = base["tr_playmaking_tovs"].copy(), base["hc_playmaking_tovs"].copy()
    tr_t.index, hc_t.index = tr_t.index.astype("int64"), hc_t.index.astype("int64")
    fouled = base["ft_assist"].copy()
    fouled.index = fouled.index.astype("int64")
    ob_bad = bad_pass_evidence(df_stg)
    if rs is not None:
        shares = rs[["share_onball", "share_transition", "share_connective"]].dropna()
        shares.columns = psplit.CATS
        shares.index = shares.index.astype("int64")
        if psplit.counted(cfg["SEASON"], "playoffs") is not None:
            sp = psplit.split(cfg["SEASON"], "playoffs", st_idx, tpm, tr_t, hc_t, rs_shares=shares,
                              fouled=fouled, bad_evidence=ob_bad)
        else:
            sp = psplit.split_from_shares(tpm, shares, tr_t, hc_t, bad_evidence=ob_bad)
    else:
        sp = psplit.split(cfg["SEASON"], "regular", st_idx, tpm, tr_t, hc_t, fouled=fouled, bad_evidence=ob_bad)
    sp.index = base.index
    base["est_ob_pm_plays"] = sp["ob_plays"]
    base["est_cn_pm_plays"] = sp["cn_plays"]
    base["est_tr_pm_plays"] = sp["tr_plays"]
    base["ob_playmaking_tovs"] = sp["ob_tovs"]
    base["cn_playmaking_tovs"] = sp["cn_tovs"]
    base["split_counted_frac"] = sp["counted_frac"]

    # ── Expected receiver turnovers (receiver_tovs.py) ────────────────────────
    # Passes the receiver turned over instead of shooting, at the league's rate per completed pass in each
    # context: passing plays worth no points, with the turnover penalty, kept out of his bad passes.
    ob_r, cn_r, tr_r, rinfo = rtov.rates(cfg["SEASON"], "playoffs" if rs is not None else "regular",
                                         df_stg, pt2, base.index)
    comp = {
        "ob": (base["est_ob_pm_plays"] - base["ob_playmaking_tovs"]).clip(lower=0.0),
        "cn": (base["est_cn_pm_plays"] - base["cn_playmaking_tovs"]).clip(lower=0.0),
        "tr": (base["est_tr_pm_plays"] - base["tr_playmaking_tovs"]).clip(lower=0.0),
    }
    base["ob_receiver_tovs"] = comp["ob"] * ob_r
    base["cn_receiver_tovs"] = comp["cn"] * cn_r
    base["tr_receiver_tovs"] = comp["tr"] * tr_r
    base["receiver_tovs"] = base["ob_receiver_tovs"] + base["cn_receiver_tovs"] + base["tr_receiver_tovs"]
    base["est_ob_pm_plays"] = base["est_ob_pm_plays"] + base["ob_receiver_tovs"]
    base["est_cn_pm_plays"] = base["est_cn_pm_plays"] + base["cn_receiver_tovs"]
    base["est_tr_pm_plays"] = base["est_tr_pm_plays"] + base["tr_receiver_tovs"]
    base["total_playmaking_plays"] = base["total_playmaking_plays"] + base["receiver_tovs"]

    # ── LG_AVG_PPPA (league average points per playmaking action) ─────────────
    lg_avg_pppa = (
        base["playmaking_pts"].sum()
        / base["playmaking_plays_ex_tov"].sum()
    )

    # ── PPPA (padded) — needs LG_AVG_PPPA ────────────────────────────────────
    base["actual_pppa"] = (
        base["playmaking_pts"] / base["playmaking_plays_ex_tov"]
    ).where(base["playmaking_plays_ex_tov"] > 0, 0.0)

    # Padding target: the league average, or from XFG_FIRST_SEASON on the passer's shot-quality
    # estimate, rescaled so its play-weighted league average equals LG_AVG_PPPA.
    plays, pts = base["playmaking_plays_ex_tov"], base["playmaking_pts"]
    if shot_quality is None and rs is not None:
        # Playoffs: his regular-season padded PPPA (the league's where he has none) for his opponents,
        # rescaled so its play-weighted average equals the playoffs' LG_AVG_PPPA. Playoff passers are
        # better than the league's average passer, so without the rescale padding would lift them all.
        ids = base.index.to_series().astype("int64")
        x = ids.map(rs["pppa_padded"]).fillna(rs["LG_AVG_PPPA"].iloc[0]).to_numpy() * opp_scale(ids, plays, cfg)
        x = pd.Series(x, index=base.index)
        has = plays > 0
        base["pppa_target"] = x * (lg_avg_pppa * plays[has].sum() / (x[has] * plays[has]).sum())
        padding = cfg["PADDING_VOLUME"]
    elif shot_quality is None:
        base["pppa_target"] = lg_avg_pppa
        padding = cfg["EARLY_PADDING_VOLUME"] if early else cfg["PADDING_VOLUME"]
    else:
        est, est_lg = shot_quality
        x = pd.Series(est.reindex(base.index.astype("int64")).fillna(est_lg).to_numpy(), index=base.index)
        has = plays > 0
        base["pppa_target"] = x * (lg_avg_pppa * plays[has].sum() / (x[has] * plays[has]).sum())
        padding = cfg["XFG_PADDING_VOLUME"]

    base["pppa_padded"] = (
        (base["pppa_target"] * padding + pts) / (plays + padding)
    ).where(plays > 0, 0.0)
    if early and rs is None:
        # Estimated plays and points: padding pulls passers together more than in full data, so each
        # passer's gap from the league average is stretched (EARLY_STRETCH). The playoffs start from his
        # regular-season padded rate, already stretched.
        base["pppa_padded"] = (lg_avg_pppa + cfg["EARLY_STRETCH"] * (base["pppa_padded"] - lg_avg_pppa)
                               ).where(plays > 0, 0.0)

    # Connective passing quality relative to on-ball passing (Synergy; the regular season's in the playoffs)
    cn_ratio = (float(rs["CN_PPP_RATIO"].iloc[0]) if rs is not None and "CN_PPP_RATIO" in rs
                else psplit.connective_ratio(cfg["SEASON"], cfg["CN_PPP_RATIO_DEFAULT"]))
    aggregates = {
        "LG_AVG_PPPA": lg_avg_pppa,
        "CN_PPP_RATIO": cn_ratio,
        "RECEIVER_TOV_RATE": {"onball": float((ob_r * comp["ob"]).sum() / comp["ob"].sum()),
                              "connective": cn_r, "transition": tr_r, **rinfo},
    }

    player_df = base.reset_index()
    return player_df, aggregates


# ── Phase 3b ─────────────────────────────────────────────────────────────────

def phase3b_passing(
    pt3a: pd.DataFrame,
    tr_ppp_ratio: float,
    cfg: dict,
    cn_ppp_ratio: float = 1.0,
) -> pd.DataFrame:
    """
    Phase 3b: points on each kind of passing play, from his one quality (padded PPPA).

    His passing plays are split three ways in Phase 3a (passing_split.py), each with its bad passes and
    expected receiver turnovers (receiver_tovs.py). A completed transition pass is worth TR_PPP_RATIO completed on-ball passes and a completed connective
    pass CN_PPP_RATIO, so with completed passes ob_c, cn_c, tr_c (plays less bad passes) his points per
    completed on-ball pass (plays less bad passes and receiver turnovers) are:
        denom              = ob_c + cn_c * CN_PPP_RATIO + tr_c * TR_PPP_RATIO
        est_actual_hc_pppa = playmaking_pts / denom                       (per completed on-ball pass)
        est_ob_pm_pts      = ob_c * est_actual_hc_pppa
        est_cn_pm_pts      = cn_c * est_actual_hc_pppa * CN_PPP_RATIO
        est_tr_pm_pts      = tr_c * est_actual_hc_pppa * TR_PPP_RATIO
    The three add up to his points whatever his mix or his bad passes in each. The padded points
    (pppa_padded * completed passes) are split the same way; the padded rates downstream use are per
    passing play including bad passes and receiver turnovers (worth nothing), e.g. hc_padded_pppa = padded on-ball points / ob.
    est_hc_pm_plays_final / est_hc_pm_pts are on-ball + connective (the half court).
    """
    df = pt3a.copy()
    ob, cn, tr = df["est_ob_pm_plays"], df["est_cn_pm_plays"], df["est_tr_pm_plays"]
    ob_c = (ob - df["ob_playmaking_tovs"].fillna(0.0) - df["ob_receiver_tovs"].fillna(0.0)).clip(lower=0.0)
    cn_c = (cn - df["cn_playmaking_tovs"].fillna(0.0) - df["cn_receiver_tovs"].fillna(0.0)).clip(lower=0.0)
    tr_c = (tr - df["tr_playmaking_tovs"].fillna(0.0) - df["tr_receiver_tovs"].fillna(0.0)).clip(lower=0.0)
    df["est_tr_pm_plays_final"] = tr
    df["est_hc_pm_plays_final"] = ob + cn
    denom = ob_c + cn_c * cn_ppp_ratio + tr_c * tr_ppp_ratio
    df["est_actual_hc_pppa"] = (df["playmaking_pts"] / denom).where(denom > 0, 0.0)
    df["est_actual_tr_pppa"] = df["est_actual_hc_pppa"] * tr_ppp_ratio
    df["est_ob_pm_pts"] = ob_c * df["est_actual_hc_pppa"]
    df["est_cn_pm_pts"] = cn_c * df["est_actual_hc_pppa"] * cn_ppp_ratio
    df["est_tr_pm_pts"] = tr_c * df["est_actual_tr_pppa"]
    df["est_hc_pm_pts"] = df["est_ob_pm_pts"] + df["est_cn_pm_pts"]
    x_pad = (df["pppa_padded"] * df["playmaking_plays_ex_tov"] / denom).where(denom > 0, 0.0)
    df["hc_padded_pppa"] = (ob_c * x_pad / ob).where(ob > 0, x_pad)
    df["cn_padded_pppa"] = (cn_c * x_pad * cn_ppp_ratio / cn).where(cn > 0, x_pad * cn_ppp_ratio)
    df["tr_padded_pppa"] = (tr_c * x_pad * tr_ppp_ratio / tr).where(tr > 0, x_pad * tr_ppp_ratio)
    return df


# ── On-ball averages ─────────────────────────────────────────────────────────

_ON_BALL_SCORING_SLUGS = ["iso", "prballhandler", "postup", "misc"]


def onball_averages(pt1a: dict[str, pd.DataFrame], pt3b: pd.DataFrame, cfg: dict) -> dict:
    """
    League averages across all on-ball plays: scoring plays in ISO, PNRBH, Post-Up and Misc,
    plus on-ball passing plays (out of his own isolation, pick-and-roll and post-ups). Every on-ball
    play, and every off-ball or transition play above or below expected volume, is judged against these.

        OB_AVG_PPP  = (on-ball scoring pts + on-ball passing pts) / (scoring plays + on-ball passing plays)
        OB_TOV_RATE = (on-ball scoring TOVs + on-ball bad passes + receiver turnovers) / (same plays)
        OB_NET_PPP  = OB_AVG_PPP + TOV_PENALTY * OB_TOV_RATE

    Passing points are actual (est_ob_pm_pts), not padded.
    """
    pts   = sum(pt1a[s]["pts"].sum()           for s in _ON_BALL_SCORING_SLUGS if s in pt1a)
    plays = sum(pt1a[s]["scoring_plays"].sum() for s in _ON_BALL_SCORING_SLUGS if s in pt1a)
    tovs  = sum(pt1a[s]["scoring_tovs"].sum()  for s in _ON_BALL_SCORING_SLUGS if s in pt1a)
    pts   += pt3b["est_ob_pm_pts"].sum()
    plays += pt3b["est_ob_pm_plays"].sum()
    tovs  += pt3b["ob_playmaking_tovs"].sum() + pt3b["ob_receiver_tovs"].sum()
    avg  = pts / plays
    rate = tovs / plays
    return {
        "OB_AVG_PPP":  avg,
        "OB_TOV_RATE": rate,
        "OB_NET_PPP":  avg + cfg["TOV_PENALTY"] * rate,
    }


def hc_playmaking_pab(pt3b: pd.DataFrame, ob: dict, cfg: dict) -> pd.DataFrame:
    """
    On-ball passing PAB, judged against the on-ball average.

    Padded PPPA is points per passing play with bad passes counted as plays worth nothing, so it
    applies to every on-ball passing play.

        xtov              = ob plays * OB_TOV_RATE
        padding_adj       = ob plays * SUM(hc_padded_pppa * ob plays - est_ob_pm_pts) / SUM(ob plays)
        ob_playmaking_pab = hc_padded_pppa * ob plays + TOV_PENALTY * (ob bad passes + receiver TOs)
                            - ob plays * OB_AVG_PPP - TOV_PENALTY * xtov - padding_adj

    Padded passing is compared with the league's padded passing: we pull each passer toward the target,
    and those pulls don't cancel across the league. padding_adj takes the league's net gain from padding
    back off every on-ball passing play, so the On-ball category nets to zero.

    Returns pt3b with added columns xtov, padding_adj, ob_playmaking_pab (and hc_playmaking_pab, the
    same until connective_pab adds the connective part).
    """
    df = pt3b.copy()
    pen = cfg["TOV_PENALTY"]
    n = df["est_ob_pm_plays"]
    df["xtov"] = n * ob["OB_TOV_RATE"]
    gain = (df["hc_padded_pppa"] * n - df["est_ob_pm_pts"]).sum()
    df["padding_adj"] = n * (gain / n.sum()) if n.sum() > 0 else 0.0
    df["ob_playmaking_pab"] = (
        df["hc_padded_pppa"] * n
        + pen * (df["ob_playmaking_tovs"] + df["ob_receiver_tovs"])
        - n * ob["OB_AVG_PPP"] * opp_scale(df["PLAYER_ID"], n, cfg)   # playoffs: his opponents
        - pen * df["xtov"]
        - df["padding_adj"]
    )
    df["hc_playmaking_pab"] = df["ob_playmaking_pab"]
    return df


def connective_pab(pt3b: pd.DataFrame, ob: dict, cfg: dict, share: float,
                   expected: pd.Series) -> pd.DataFrame:
    """
    Connective passing PAB, as an off-ball play type. With n = his connective plays, E = expected plays
    for his position (volume_baseline.expected_one), extra = share * (n - E), each extra play valued as
    the on-ball play it displaced:

        cn_avg, cn_tov_rate = league connective points (actual) and bad passes + receiver turnovers per
                              connective play
        baseline   = ((n - extra) * cn_avg + extra * OB_AVG_PPP) * opponent scale (playoffs)
        cn_xtov    = (n - extra) * cn_tov_rate + extra * OB_TOV_RATE
        padding_adj = n * SUM(cn_padded_pppa * n - est_cn_pm_pts) / SUM(n)
        cn_playmaking_pab = cn_padded_pppa * n + TOV_PENALTY * (cn bad passes + receiver TOs)
                            - baseline - TOV_PENALTY * cn_xtov - padding_adj
        cn_volume_credit  = extra * ((cn_avg + TOV_PENALTY * cn_tov_rate) - OB_NET_PPP)

    hc_playmaking_pab becomes on-ball + connective.
    """
    df = pt3b.copy()
    pen = cfg["TOV_PENALTY"]
    n = df["est_cn_pm_plays"]
    tot = n.sum()
    cn_avg = df["est_cn_pm_pts"].sum() / tot if tot > 0 else 0.0
    cn_tovs = df["cn_playmaking_tovs"] + df["cn_receiver_tovs"]
    cn_rate = cn_tovs.sum() / tot if tot > 0 else 0.0
    df["cn_expected_plays"] = df["PLAYER_ID"].astype("int64").map(expected).fillna(0.0).to_numpy()
    extra = share * (n - df["cn_expected_plays"])
    df["cn_lg_avg_ppp"], df["cn_lg_tov_rate"] = cn_avg, cn_rate
    df["cn_baseline"] = ((n - extra) * cn_avg + extra * ob["OB_AVG_PPP"]) * opp_scale(df["PLAYER_ID"], n, cfg)
    df["cn_xtov"] = (n - extra) * cn_rate + extra * ob["OB_TOV_RATE"]
    gain = (df["cn_padded_pppa"] * n - df["est_cn_pm_pts"]).sum()
    df["cn_padding_adj"] = n * (gain / tot) if tot > 0 else 0.0
    df["cn_playmaking_pab"] = (df["cn_padded_pppa"] * n + pen * cn_tovs
                               - df["cn_baseline"] - pen * df["cn_xtov"] - df["cn_padding_adj"])
    df["cn_volume_credit"] = extra * ((cn_avg + pen * cn_rate) - ob["OB_NET_PPP"])
    df["hc_playmaking_pab"] = df["ob_playmaking_pab"] + df["cn_playmaking_pab"]
    return df


# ── Phase 4 ──────────────────────────────────────────────────────────────────

def phase4_transition(
    pt2: pd.DataFrame,
    pt3b: pd.DataFrame,
    ob: dict,
    cfg: dict,
    share: float,
    expected: pd.Series,
    sq_adj: pd.Series | None = None,
) -> pd.DataFrame:
    """
    Phase 4: Transition Playmaking — second pass of Transition.

    Adds playmaking columns to the Phase 2 Transition DataFrame using the
    HC/TR split from Phase 3b, then computes Points Created with a
    scoring/playmaking decomposition.

    Playmaking points created (PC) are his actual transition playmaking points. His playmaking rPC
    uses his padded transition PPPA instead (tr_padded_pppa, the same padding as the half court),
    compared with the league's padded transition passing as in the half court (hc_playmaking_pab):
        playmaking_pts_padded = playmaking_plays * tr_padded_pppa
        padding_adj           = playmaking_plays * SUM(playmaking_pts_padded - playmaking_pts)
                                                 / SUM(playmaking_plays)

    Transition plays are scoring plays + playmaking plays. The league transition average and
    turnover rate are over those plays (rows with an NBA.com transition row), from actual points:
        lg_tr_avg_ppp  = SUM(pts + playmaking_pts) / SUM(total_plays)
        lg_tr_tov_rate = SUM(tov_total + receiver_tovs) / SUM(total_plays)
    (tov_total = scoring TOVs + transition bad passes, NBA.com transition TOVs; the rate and the penalty
    also count his passes' expected receiver turnovers, receiver_tovs, which aren't his turnovers.)

    Baseline, with n = total_plays, E = expected plays, extra = share * (n - E), and each extra
    play valued as the on-ball play it displaced:
        prf_baseline = (n - extra) * lg_tr_avg_ppp  + extra * OB_AVG_PPP
        xtov         = (n - extra) * lg_tr_tov_rate + extra * OB_TOV_RATE
    Baseline points and expected TOVs are split between scoring and playmaking by their plays.
    From XFG_FIRST_SEASON on, the scoring baseline also adds sq_adj: the quality of the transition
    shots his passers set up for him (passer_shooter_split.py). The playmaking baseline also adds
    padding_adj, so the category nets to zero.

    Args:
        pt2:      Phase 2 per-player Transition DataFrame.
                  Required columns: PLAYER_ID, poss, pts, poss_played,
                  tov_total, scoring_tovs, transition_playmaking_tovs, scoring_plays.
        pt3b:     Phase 3b output DataFrame.
                  Required columns: PLAYER_ID, est_tr_pm_plays_final, est_tr_pm_pts, tr_padded_pppa.
        ob:       On-ball averages (onball_averages).
        cfg:      Config dict (needs TOV_PENALTY).
        share:    Player's share of transition volume (config VOLUME_SHARE["transition"]).
        expected: Expected transition plays (scoring + playmaking) by PLAYER_ID.

    Returns:
        pt2 DataFrame augmented with:
            playmaking_plays, playmaking_pts, playmaking_pts_padded, playmaking_tovs,
            transition_prf, total_plays, transition_poss_per_100,
            tov_penalty_val, prf_w_tov,
            lg_tr_avg_ppp, lg_tr_tov_rate, expected_plays, volume_credit,
            xtov, x_playmaking_tovs, baseline_ppp,
            prf_baseline, padding_adj, baseline_xtov_penalty, prf_baseline_w_xtov,
            points_created,
            scoring_prf_w_tov, x_scoring_tovs, scoring_prf_baseline_w_xtov,
            scoring_points_created,
            playmaking_prf_w_tov, playmaking_prf_baseline_w_xtov,
            playmaking_points_created
    """
    df = pt2.copy()
    pen = cfg["TOV_PENALTY"]

    # ── Join Phase 3b playmaking inputs ──────────────────────────────────────
    pm = pt3b[["PLAYER_ID", "est_tr_pm_plays_final", "est_tr_pm_pts", "tr_padded_pppa", "tr_receiver_tovs"]].copy()
    df = df.merge(pm, on="PLAYER_ID", how="left")
    df["est_tr_pm_plays_final"] = df["est_tr_pm_plays_final"].fillna(0.0)
    df["est_tr_pm_pts"]         = df["est_tr_pm_pts"].fillna(0.0)
    df["tr_padded_pppa"]        = df["tr_padded_pppa"].fillna(0.0)
    df["receiver_tovs"]         = df["tr_receiver_tovs"].fillna(0.0)

    df["playmaking_plays"] = df["est_tr_pm_plays_final"]
    df["playmaking_pts"]   = df["est_tr_pm_pts"]
    df["playmaking_pts_padded"] = df["playmaking_plays"] * df["tr_padded_pppa"]
    df["playmaking_tovs"]  = df["transition_playmaking_tovs"]

    # ── PRF and Total Plays ───────────────────────────────────────────────────
    df["transition_prf"] = df["playmaking_pts"] + df["pts"]
    # Counts left a rounding error away from zero by scaling (a player with no transition plays) are zero:
    # later steps divide by them
    for c in ("scoring_plays", "playmaking_plays"):
        df[c] = df[c].where(df[c].abs() > 1e-9, 0.0)
    df["total_plays"]    = df["scoring_plays"] + df["playmaking_plays"]

    # ── Transition Poss/100 ───────────────────────────────────────────────────
    df["transition_poss_per_100"] = (
        100 * df["total_plays"] / df["poss_played"]
    ).where(df["poss_played"] > 0, 0.0)

    # ── TOV penalty and PRF w/ TOV ────────────────────────────────────────────
    # rPC side: padded playmaking points (PC above stays actual)
    df["tov_penalty_val"] = (df["tov_total"] + df["receiver_tovs"]) * pen
    df["prf_w_tov"]       = df["pts"] + df["playmaking_pts_padded"] + df["tov_penalty_val"]

    # ── League transition average and TOV rate (scoring + playmaking plays) ───
    tr_plays = df["total_plays"].sum()
    tr_avg   = df["transition_prf"].sum() / tr_plays
    tr_rate  = (df["tov_total"] + df["receiver_tovs"]).sum() / tr_plays
    df["lg_tr_avg_ppp"]  = tr_avg
    df["lg_tr_tov_rate"] = tr_rate

    # ── Baseline ──────────────────────────────────────────────────────────────
    n = df["total_plays"]
    df["expected_plays"] = df["PLAYER_ID"].astype("int64").map(expected).fillna(0.0).to_numpy()
    extra = share * (n - df["expected_plays"])
    df["prf_baseline"]  = ((n - extra) * tr_avg  + extra * ob["OB_AVG_PPP"]) * opp_scale(df["PLAYER_ID"], n, cfg)
    df["xtov"]          = (n - extra) * tr_rate + extra * ob["OB_TOV_RATE"]
    df["volume_credit"] = extra * ((tr_avg + pen * tr_rate) - ob["OB_NET_PPP"])
    df["baseline_ppp"]  = (df["prf_baseline"] / n.where(n > 0)).fillna(tr_avg)

    # ── PRF baseline and Points Created ──────────────────────────────────────
    df["sq_adj"] = 0.0
    if sq_adj is not None:
        pid = df["PLAYER_ID"].astype("int64")
        first = ~pid.duplicated()
        df.loc[first, "sq_adj"] = pid[first].map(sq_adj).fillna(0.0).to_numpy()
    pm_plays = df["playmaking_plays"]
    gain = (df["playmaking_pts_padded"] - df["playmaking_pts"]).sum()
    df["padding_adj"] = pm_plays * (gain / pm_plays.sum()) if pm_plays.sum() > 0 else 0.0
    df["baseline_xtov_penalty"] = df["xtov"] * pen
    df["prf_baseline_w_xtov"]   = (df["prf_baseline"] + df["baseline_xtov_penalty"] + df["sq_adj"]
                                   + df["padding_adj"])
    df["points_created"]        = df["prf_w_tov"] - df["prf_baseline_w_xtov"]

    # Baseline and expected TOVs split between scoring and playmaking by their plays
    # (all to scoring when n = 0)
    sc_share = (df["scoring_plays"] / n.where(n > 0)).fillna(1.0)
    df["x_playmaking_tovs"] = df["xtov"] * (1 - sc_share)
    df["x_scoring_tovs"]    = df["xtov"] - df["x_playmaking_tovs"]

    # ── Scoring decomposition ─────────────────────────────────────────────────
    df["scoring_prf_w_tov"]          = df["pts"] + pen * df["scoring_tovs"]
    df["scoring_prf_baseline_w_xtov"] = (df["prf_baseline"] * sc_share + pen * df["x_scoring_tovs"]
                                          + df["sq_adj"])
    df["scoring_points_created"] = df["scoring_prf_w_tov"] - df["scoring_prf_baseline_w_xtov"]

    # ── Playmaking decomposition ──────────────────────────────────────────────
    df["playmaking_prf_w_tov"]          = (df["playmaking_pts_padded"]
                                           + pen * (df["playmaking_tovs"] + df["receiver_tovs"]))
    df["playmaking_prf_baseline_w_xtov"] = (df["prf_baseline"] * (1 - sc_share) + pen * df["x_playmaking_tovs"]
                                            + df["padding_adj"])
    df["playmaking_points_created"] = df["playmaking_prf_w_tov"] - df["playmaking_prf_baseline_w_xtov"]

    return df


# ── Playtype slug groups (used by Phase 5 and Phase 6) ───────────────────────

_ON_BALL_SLUGS    = ["iso", "prballhandler", "postup", "misc"]
# Roll/Pop is calculated as one play type and shown as two (roll_pop_parts): rolls in Crash, pops in Space
_SPACE_SLUGS      = ["spotup", "offscreen", "handoff", sz.POP]
_CRASH_SLUGS      = ["cut", "offrebound", sz.ROLL]
_ALL_SCORING_SLUGS = _ON_BALL_SLUGS + ["prrollman", "handoff", "spotup", "offscreen", "cut", "offrebound"]


# ── Phase 6 ──────────────────────────────────────────────────────────────────


def _sum_pt1b(pt1b: dict[str, pd.DataFrame], slugs: list[str], col: str) -> pd.Series:
    """Sum a column from pt1b across slugs, indexed by PLAYER_ID."""
    frames = [
        pt1b[s].set_index("PLAYER_ID")[col].rename(s)
        for s in slugs
        if s in pt1b
    ]
    if not frames:
        return pd.Series(dtype=float)
    return pd.concat(frames, axis=1).fillna(0.0).sum(axis=1)


def _rates(base: pd.DataFrame, raw_col: str, gp: pd.Series, mins: pd.Series,
           poss: pd.Series) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Return (per_g, per_36, per_75) Series for a raw total column."""
    per_g   = base[raw_col] / gp
    per_36  = base[raw_col] / mins.clip(lower=1e-9) * 36
    per_75  = base[raw_col] / poss.clip(lower=1e-9) * 75
    return per_g, per_36, per_75


_DRIVER_RTS = ["Total", "On-ball", "Off-ball", "Off-ball: Space", "Off-ball: Crash", "Transition"]
_DRIVER_RPE = ["Total", "On-ball", "Off-ball: Connect", "Transition"]
_DRIVER_ALL = ["Total", "On-ball", "Off-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
               "Transition", "Scoring", "Playmaking"]


def driver_columns(pt1b: dict[str, pd.DataFrame], pt3b: pd.DataFrame, pt4: pd.DataFrame,
                   vol_sc: pd.Series, vol_pm: pd.Series, ob_E: float, poss: pd.Series, gp: pd.Series,
                   mins: pd.Series, has: dict[str, pd.Series], cfg: dict) -> dict[str, pd.Series]:
    """
    What drives rPC: rTS, rPE, rTOV and rPlays by context. Spec: docs/calculation_spec.md, "What drives rPC".

    Each is built from groups of plays that rPC compares with one league average: on-ball shots (his
    isolation, pick-and-roll, post-up and misc scoring plays), on-ball passes, each off-ball play type (rolls
    and pops share Roll/Pop's), connective passes, transition shots and transition passes. A context adds
    up its groups; Total adds up all of them.

    rTS   = (shot points - baseline points) / (2 x the larger of his shots and his share of shots).
            Shots = scoring plays less scoring turnovers. Baseline points = shots x the group's league
            points per shot x opponent scale (playoffs) + shot quality from his passers (sq_adj) - the
            volume part rPC gives the group's shots. His share of shots: the plays rPC doesn't hold him
            responsible for, E + (1 - share) x (plays - E) with E his expected plays and share the config
            volume share, x the group's league shots per play. Below his share, the shots he left go to
            teammates at the cost the volume part measures, so rTS covers his whole share of shots.
    rPE   = (pass value - baseline value) / (2 x the larger of his passes and his share of passes), the
            same way. Passes = passing plays less bad passes. Pass value = padded passing points +
            TOV_PENALTY x receiver turnovers, as in rPC; the baseline is passes x the league's pass
            value per pass in the group, less the volume part.
    rTOV  = (his turnovers - expected turnovers) / plays: negative is fewer than expected. His turnovers:
            scoring turnovers and bad passes (not receiver turnovers); expected: each group's plays x its
            league rate of the same.
    rPlays = plays - expected plays. On-ball: the equal share (onball_volume.py) per 75 x his possessions,
            split between scoring and passing by the league's shares for the Scoring and Playmaking views;
            off-ball play types, connective passing and transition: rPC's expected plays for his position
            (transition split between scoring and passing by the league's shares).

    Volume parts: on-ball vol_sc / vol_pm; off-ball play types, connective passing and transition the
    volume credit (transition's split by his scoring and passing plays; rolls and pops by their plays).
    rTS and rPE are blank under MIN_PLAYS_RORTG shots or passes in the context, rTOV under as many plays. Fractions
    (x 100 for the CSV).

    Title baseline (cfg["TITLE_D"], title_baseline.py): each group's baseline also has the title baseline's
    rise in its average on all his plays, as rPC does (the volume part already has its share), so rTS and
    rPE compare him with a title winner's players; rTOV stays the league's.
    """
    pen = cfg["TOV_PENALTY"]
    idx = poss.index
    td = cfg.get("TITLE_D") or {}
    rise = lambda key: td.get(key, 0.0)

    def agg(frame: pd.DataFrame, col: str, how: str = "sum") -> pd.Series:
        if col not in frame.columns:
            return pd.Series(0.0, index=idx)
        g = frame.groupby(frame["PLAYER_ID"].astype("int64"))[col]
        return (g.sum() if how == "sum" else g.max()).reindex(idx).fillna(0.0)

    def opp(plays: pd.Series) -> pd.Series:
        return pd.Series(opp_scale(pd.Series(idx, index=idx), plays, cfg), index=idx)

    zero = pd.Series(0.0, index=idx)
    # Totals by context: shots S, shot points P, baseline B, scoring plays/turnovers n_s/t_s, expected x_s;
    # passes: plays n_p, bad passes b, value V, baseline Bp, expected x_p; expected plays e_s / e_p
    # D / Dp: the larger of his shots / passes and his share of them
    keys = ["S", "D", "P", "B", "n_s", "t_s", "x_s", "n_p", "b", "V", "Bp", "Dp", "x_p", "e_s", "e_p"]
    ctx = {c: {k: zero.copy() for k in keys} for c in _DRIVER_ALL}

    def add(contexts: list[str], **vals):
        for c in contexts:
            for k, v in vals.items():
                ctx[c][k] = ctx[c][k] + v.reindex(idx).fillna(0.0)

    def his_share(n: pd.Series, e: pd.Series, share: float) -> pd.Series:
        """Plays rPC doesn't hold him responsible for: expected plays + (1 - share) x the gap from them."""
        return (e + (1 - share) * (n - e)).clip(lower=0.0)

    def shots(frames: list[pd.DataFrame], extra: pd.Series, share_plays: pd.Series,
              lg: list[pd.DataFrame] | None = None):
        """Sums for one shot group: frames are his rows, lg the league's (frames if not given)."""
        lg = lg or frames
        lg_pts = sum(f["pts"].sum() for f in lg)
        lg_n = sum(f["scoring_plays"].sum() for f in lg)
        lg_t = sum(f["scoring_tovs"].sum() for f in lg)
        P = sum(agg(f, "pts") for f in frames)
        n = sum(agg(f, "scoring_plays") for f in frames)
        t = sum(agg(f, "scoring_tovs") for f in frames)
        S = n - t
        B = S * (lg_pts / (lg_n - lg_t)) * opp(n) - extra
        D = np.maximum(S, share_plays * (1 - lg_t / lg_n))
        return dict(S=S, D=D, P=P, B=B, n_s=n, t_s=t, x_s=n * (lg_t / lg_n))

    # On-ball shots: one group, as rPC uses one on-ball average. His share of on-ball plays from the equal
    # share (onball_volume.py), split between shots and passes by the league's on-ball scoring share.
    obf = [pt1b[s] for s in _ON_BALL_SLUGS if s in pt1b]
    sq_ob = sum(agg(f, "sq_adj") for f in obf)
    n_ob = agg(pt3b, "est_ob_pm_plays")
    n_obs = sum(agg(f, "scoring_plays") for f in obf)
    lg_ob_sc = n_obs.sum() / max((n_obs + n_ob).sum(), 1e-9)
    e_ob = (ob_E * poss.fillna(0.0) / 75).clip(lower=0.0)
    sh_ob = his_share(n_obs + n_ob, e_ob, cfg["OB_VOLUME_SHARE"])
    add(["Total", "On-ball", "Scoring"], **shots(obf, vol_sc - sq_ob - n_obs * rise("onball"), sh_ob * lg_ob_sc))

    # Off-ball play types (rolls and pops at Roll/Pop's league average, his volume part and sq_adj split by plays)
    groups = {"spotup": ["Off-ball: Space"], "offscreen": ["Off-ball: Space"], "handoff": ["Off-ball: Space"],
              "cut": ["Off-ball: Crash"], "offrebound": ["Off-ball: Crash"]}
    for slug, where in groups.items():
        if slug not in pt1b:
            continue
        f = pt1b[slug]
        e = agg(f, "expected_plays", "max")
        d = shots([f], agg(f, "volume_credit") - agg(f, "sq_adj") - agg(f, "scoring_plays") * rise(slug),
                  his_share(agg(f, "scoring_plays"), e, cfg["VOLUME_SHARE"][slug]))
        add(["Total", "Off-ball", "Scoring"] + where, **d, e_s=e)
    if "prrollman" in pt1b and sz.ROLL in pt1b:
        rp = pt1b["prrollman"]
        n_rp = agg(rp, "scoring_plays")
        lg_w = pt1b[sz.POP]["scoring_plays"].sum() / max(rp["scoring_plays"].sum(), 1e-9)
        e_rp = agg(rp, "expected_plays", "max")
        sh_rp = his_share(n_rp, e_rp, cfg["VOLUME_SHARE"]["prrollman"])
        for part, where in ((sz.POP, "Off-ball: Space"), (sz.ROLL, "Off-ball: Crash")):
            f = pt1b[part]
            w = (agg(f, "scoring_plays") / n_rp.where(n_rp.abs() > 1e-9)).fillna(
                lg_w if part == sz.POP else 1 - lg_w)
            d = shots([f], w * (agg(rp, "volume_credit") - agg(rp, "sq_adj"))
                      - agg(f, "scoring_plays") * rise("prrollman"), w * sh_rp, lg=[rp])
            add(["Total", "Off-ball", "Scoring", where], **d, e_s=w * e_rp)

    # Passes: (his plays, bad passes, receiver turnovers, padded points, volume part, his share of plays,
    # contexts, expected plays)
    def passes(n, b, r, padded, extra, share_plays, contexts, e=None):
        V = padded + pen * r
        lg_val = V.sum() / (n - b).sum() if (n - b).sum() > 0 else 0.0
        lg_rate = b.sum() / n.sum() if n.sum() > 0 else 0.0
        add(contexts, n_p=n, b=b, V=V, Bp=(n - b) * lg_val * opp(n) - extra,
            Dp=np.maximum(n - b, share_plays * (1 - lg_rate)), x_p=n * lg_rate,
            **({"e_p": e} if e is not None else {}))

    passes(n_ob, agg(pt3b, "ob_playmaking_tovs"), agg(pt3b, "ob_receiver_tovs"),
           agg(pt3b, "hc_padded_pppa", "max") * n_ob, vol_pm - n_ob * rise("onball"), sh_ob * (1 - lg_ob_sc),
           ["Total", "On-ball", "Playmaking"])
    n_cn = agg(pt3b, "est_cn_pm_plays")
    e_cn = agg(pt3b, "cn_expected_plays", "max")
    passes(n_cn, agg(pt3b, "cn_playmaking_tovs"), agg(pt3b, "cn_receiver_tovs"),
           agg(pt3b, "cn_padded_pppa", "max") * n_cn, agg(pt3b, "cn_volume_credit") - n_cn * rise("connective"),
           his_share(n_cn, e_cn, cfg["VOLUME_SHARE"]["connective"]),
           ["Total", "Off-ball", "Off-ball: Connect", "Playmaking"], e=e_cn)

    # Transition: shots and passes, his volume part split by their plays; expected plays by the league's
    n_trs, n_trp = agg(pt4, "scoring_plays"), agg(pt4, "playmaking_plays")
    n_tr = n_trs + n_trp
    sc_share = (n_trs / n_tr.where(n_tr > 0)).fillna(1.0)
    v_tr = agg(pt4, "volume_credit")
    lg_trs = pt4["scoring_plays"].sum() / max(pt4["total_plays"].sum(), 1e-9)
    e_tr = agg(pt4, "expected_plays", "max")
    sh_tr = his_share(n_tr, e_tr, cfg["VOLUME_SHARE"]["transition"])
    add(["Total", "Transition", "Scoring"],
        **shots([pt4], v_tr * sc_share - agg(pt4, "sq_adj") - n_trs * rise("transition"), sh_tr * lg_trs),
        e_s=e_tr * lg_trs)
    passes(n_trp, agg(pt4, "playmaking_tovs"), agg(pt4, "receiver_tovs"), agg(pt4, "playmaking_pts_padded"),
           v_tr * (1 - sc_share) - n_trp * rise("transition"), sh_tr * (1 - lg_trs),
           ["Total", "Transition", "Playmaking"],
           e=e_tr * (1 - lg_trs))

    # On-ball expected plays: the equal share, split by the league's on-ball scoring share
    add(["Total", "On-ball", "Scoring"], e_s=e_ob * lg_ob_sc)
    add(["Total", "On-ball", "Playmaking"], e_p=e_ob * (1 - lg_ob_sc))

    out: dict[str, pd.Series] = {}
    rates = [("g", gp), ("36", mins.clip(lower=1e-9) / 36), ("75", poss.clip(lower=1e-9) / 75)]
    for c in _DRIVER_ALL:
        d, mask = ctx[c], has[c]
        if c in _DRIVER_RTS:
            out[f"{c} rTS"] = ((d["P"] - d["B"]) / (2 * d["D"])).where(d["S"] >= MIN_PLAYS_RORTG).where(mask)
        if c in _DRIVER_RPE:
            out[f"{c} rPE"] = ((d["V"] - d["Bp"]) / (2 * d["Dp"])).where(
                d["n_p"] - d["b"] >= MIN_PLAYS_RORTG).where(mask)
        n = d["n_s"] + d["n_p"]
        out[f"{c} rTOV"] = ((d["t_s"] + d["b"] - d["x_s"] - d["x_p"]) / n).where(n >= MIN_PLAYS_RORTG).where(mask)
        r = n - d["e_s"] - d["e_p"]
        for rate, divisor in rates:
            out[f"{c} rPlays/{rate}"] = (r / divisor).where(mask)
    return out


# Contexts for the box-score and shot-zone columns: output label -> play type slugs
_CONTEXTS = {
    "On-ball":           _ON_BALL_SLUGS,
    "Off-ball":          _SPACE_SLUGS + _CRASH_SLUGS,
    "Off-ball: Space":   _SPACE_SLUGS,
    "Off-ball: Crash":   _CRASH_SLUGS,
    "Transition":        [TRANSITION_SLUG],
}


# Play-type names in the shot chart file (transition is a context of its own)
_PLAYTYPE_LABELS = {
    "iso": "ISO", "prballhandler": "PnR ball handler", "postup": "Post-up", "misc": "Misc",
    sz.ROLL: "Roll", sz.POP: "Pop", "handoff": "Handoff", "spotup": "Spot-up", "offscreen": "Off-screen",
    "cut": "Cut", "offrebound": "Putbacks",
}
_CS_ZONES = ["16 ft-3PT", "3PT"]          # zones with a catch-and-shoot share in the shot chart file


def synergy_fg3a(raw_dir: str) -> pd.DataFrame:
    """Each player's 3PA in each play type (index PLAYER_ID, columns play-type slugs), from the Synergy
    archive (synergy_playtypes.parquet; run scripts/ingest/synergy_archive.py if it's missing)."""
    s = pd.read_parquet(os.path.join(raw_dir, "synergy_playtypes.parquet"))
    s = s[s["PLAY_TYPE"].isin(fpt.API_TO_SLUG) & s["PLAYER_ID"].notna()]
    return (s.groupby([s["PLAYER_ID"].astype("int64"), s["PLAY_TYPE"].map(fpt.API_TO_SLUG)])["FG3A"]
            .sum().unstack())


def zone_estimate(stg: pd.DataFrame, raw_dir: str) -> tuple[pd.DataFrame, dict, dict]:
    """
    Shot-zone estimate (shot_zones.py) for the players in stg (staging, one row per player, index PLAYER_ID),
    with Roll/Pop's shots split into rolls and pops (shot_zones.split_roll_pop).
    Returns (zin, est, est_rp): the estimate's inputs (index as stg), its result, and the estimate the
    Roll/Pop split uses. From camera tracking on, est_rp is est. Before it (no tracking in the season) est is
    empty, and est_rp is the same estimate with each player's catch-and-shoot and pull-up counts taken as
    typical for his play types (shot_zones.typical_tracking) and his 3PA in each play type from Synergy.
    Only the Roll/Pop split uses it; the shot chart's zones by play type wait for tracking.
    """
    def stg_col(slug: str, stat: str) -> pd.Series:
        c = f"nba_pt_{slug}__{stat}"
        return stg[c].astype(float) if c in stg.columns else pd.Series(float("nan"), index=stg.index)

    zin = pd.DataFrame(index=stg.index)
    for slug in sz.SLUGS:
        zin[f"fga_{slug}"] = stg_col(slug, "FGA")
        zin[f"fgm_{slug}"] = stg_col(slug, "FGM")
        zin[f"fg3m_{slug}"] = stg_col(slug, "FG3M")
    sz.zone_inputs(stg, zin)
    for k in ("cs", "pu"):
        for st in ("FG2A", "FG2M", "FG3A", "FG3M"):
            zin[f"{k}_{st}"] = stg.get(f"nba_trk__{k}_{st}", pd.Series(float("nan"), index=stg.index))
    zin = zin.astype(float)
    est = sz.split_roll_pop(sz.estimate(zin))
    if zin[sz._KCOLS].notna().any().any():
        return zin, est, est
    zr = zin.copy()
    f3a = synergy_fg3a(raw_dir)
    for s in sz.SLUGS:
        zr[f"fg3a_{s}"] = f3a[s].reindex(zr.index) if s in f3a.columns else float("nan")
    zr[sz._KCOLS] = sz.typical_tracking(zr)
    return zin, est, sz.split_roll_pop(sz.estimate(zr))


def _pop_fractions(est: dict, zin: pd.DataFrame) -> tuple[pd.Series, pd.Series]:
    """
    Each player's pops as a share of his Roll/Pop attempts, and of its two-point makes (index as zin).
    From the shot-zone estimate; a player without one gets the season's share over the players with one.
    """
    att, mk = est["att"], est["mk"]
    a_r, a_p = att[sz.ROLL].sum(axis=1), att[sz.POP].sum(axis=1)
    m_r, m_p = mk[sz.ROLL].sum(axis=1), mk[sz.POP].drop(columns="3PT").sum(axis=1)
    fa = (a_p / (a_r + a_p)).reindex(zin.index)
    fm = (m_p / (m_r + m_p)).reindex(zin.index)
    fa = fa.fillna(a_p.sum() / max((a_r + a_p).sum(), 1e-9))
    fm = fm.fillna(m_p.sum() / max((m_r + m_p).sum(), 1e-9))
    return fa, fm


def roll_pop_parts(rp: pd.DataFrame, est: dict, zin: pd.DataFrame, stg: pd.DataFrame,
                   cfg: dict) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Roll/Pop, calculated as one play type (Phase 1b), split into rolls (shown in Crash) and pops (shown in
    Space). Spec: docs/calculation_spec.md, "Roll and Pop".

    Shots:  his Roll/Pop attempts and two-point makes split by his pops' share in the shot-zone estimate
            (_pop_fractions); every three is a pop. Kept within attempts: pops get at least his 3PM, and
            neither part more makes than attempts.
    Points: pops get the points from their shots; rolls the rest (their shots and every free throw).
    Plays:  pops get their shots and their share of his turnovers (by shots); rolls the rest (their
            shots, their turnovers and every free-throw trip).
    Value:  one baseline per play for both (the player chooses whether to roll or pop): each part's
            baseline points and expected turnovers are his Roll/Pop ones times its share of his plays,
            so rolls + pops = Roll/Pop in points, plays, turnovers and pab.

    Args:
        rp:  Phase 1b output for prrollman.
        est, zin: zone_estimate output.
        stg: staging, one row per player, index PLAYER_ID.
    Returns (roll, pop, shots): roll and pop are rp's layout for PLAYER_ID, pts, scoring_plays,
        scoring_tovs, pab (and listed); shots has staging-style columns nba_pt_{roll,pop}__{FGA,FGM,FG3M,PTS}
        indexed by PLAYER_ID.
    """
    pen = cfg["TOV_PENALTY"]
    pid = pd.Index(rp["PLAYER_ID"].astype("int64"), name="PLAYER_ID")

    def col(stat: str) -> np.ndarray:
        c = f"nba_pt_prrollman__{stat}"
        v = stg[c] if c in stg.columns else pd.Series(0.0, index=stg.index)
        return v.astype(float).reindex(pid).fillna(0.0).to_numpy()

    a = col("FGA")
    m = np.minimum(col("FGM"), a)
    m3 = np.minimum(col("FG3M"), m)
    m2 = m - m3
    fa, fm = _pop_fractions(est, zin)
    pop_a = np.clip(a * fa.reindex(pid).fillna(0.0).to_numpy(), m3, a)
    pop_m2 = np.clip(m2 * fm.reindex(pid).fillna(0.0).to_numpy(), 0.0, pop_a - m3)
    pop_m2 = np.maximum(pop_m2, m2 - (a - pop_a))          # roll makes can't pass roll attempts

    num = lambda c: rp[c].astype(float).fillna(0.0).to_numpy()
    pts, n, tovs = num("pts"), num("scoring_plays"), num("scoring_tovs")
    pop_pts = np.minimum(2 * pop_m2 + 3 * m3, np.maximum(pts, 0.0))
    pop_tov = tovs * np.divide(pop_a, a, out=np.zeros_like(a), where=a > 0)
    pop_n = np.clip(pop_a + pop_tov, 0.0, np.maximum(n, 0.0))
    w = np.divide(pop_n, n, out=np.zeros_like(n), where=n > 0)
    baseline = pts + num("tov_penalty") - num("pab")
    pop_pab = pop_pts + (pop_tov - num("xTOVs") * w) * pen - baseline * w

    keep = ["PLAYER_ID"] + (["listed"] if "listed" in rp.columns else [])
    pop = rp[keep].copy()
    pop["pts"], pop["scoring_plays"], pop["scoring_tovs"], pop["pab"] = pop_pts, pop_n, pop_tov, pop_pab
    roll = rp[keep].copy()
    roll["pts"], roll["scoring_plays"] = pts - pop_pts, n - pop_n
    roll["scoring_tovs"], roll["pab"] = tovs - pop_tov, num("pab") - pop_pab

    shots = pd.DataFrame({
        f"nba_pt_{sz.ROLL}__FGA": a - pop_a, f"nba_pt_{sz.ROLL}__FGM": m2 - pop_m2,
        f"nba_pt_{sz.ROLL}__FG3M": 0.0, f"nba_pt_{sz.ROLL}__PTS": pts - pop_pts,
        f"nba_pt_{sz.POP}__FGA": pop_a, f"nba_pt_{sz.POP}__FGM": pop_m2 + m3,
        f"nba_pt_{sz.POP}__FG3M": m3, f"nba_pt_{sz.POP}__PTS": pop_pts,
    }, index=pid)
    return roll, pop, shots


def context_detail_columns(base: pd.DataFrame, df_stg: pd.DataFrame, pt1b: dict[str, pd.DataFrame],
                           pt4: pd.DataFrame, has: dict[str, pd.Series], zin: pd.DataFrame, est: dict,
                           chart: dict[str, pd.Series] | None = None) -> dict[str, pd.Series]:
    """
    Box-score stats, eFG% and shot zones by context. Spec: docs/calculation_spec.md,
    "Box-score stats by context" and "Shot zones by context".

    Points:    play-type points (free throws included). On-ball is his own scoring only, plus the
               free throws in no play type (technicals: nba_ft__OUTSIDE_FTM), so his contexts add up
               to his box-score points; those free throws aren't in points created.
    Assists:   his NBA.com assists, split between half court (On-ball) and Transition in proportion
               to his estimated half-court and transition playmaking plays (Phase 3b).
    Turnovers: scoring turnovers in each play type (Phase 1a); On-ball adds his half-court bad-pass
               turnovers (play-by-play); Transition is NBA.com's transition turnovers (passes included).
    eFG%:      (FGM + 0.5 * 3PM) / FGA over the context's play types (3PM from staging).
    TS%:       PTS / (2 * (FGA + 0.44 * FTA)) over the context's play types. Free throws made in a play
               type are its points less 2 x FGM less 3PM; attempts are those over his season FT%
               (NBA.com gives none by play type). Technical free throws are in no play type, so not here.
               Total TS% is his box score. Blank under MIN_SHOTS (FGA + 0.44 x FTA).
    Shot zones: shot_zones.py (zin, est: zone_estimate). eFG% in a zone is blank under MIN_SHOTS attempts
               there.
    Roll/Pop counts as rolls in Crash and pops in Space (roll_pop_parts): its parts are in pt1b and df_stg.

    chart: if given, filled with the shot chart file's columns (season FGA and catch-and-shoot share by
           zone for each context, FGA and eFG% by zone for each play type; FG%, 3PT FG% and FTA for Total,
           each context and each play type; Total FT%).

    Args:
        base: phase6 player base (index PLAYER_ID) with gp, min, poss, est_hc_pm_plays_final,
              tr_pm_plays, tr_plays, ob_plays.
        has:  "Has data?" masks by context label.
    """
    gp, mins, poss = base["gp"], base["min"], base["poss"]
    rates = [("g", gp), ("36", mins.clip(lower=1e-9) / 36), ("75", poss.clip(lower=1e-9) / 75)]
    stg = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    stg.index = stg.index.astype("int64")
    stg = stg.reindex(base.index)

    def stg_col(slug: str, stat: str) -> pd.Series:
        c = f"nba_pt_{slug}__{stat}"
        return stg[c].astype(float) if c in stg.columns else pd.Series(float("nan"), index=base.index)

    # ── Raw totals by context ────────────────────────────────────────────────
    tr4 = pt4.set_index("PLAYER_ID")
    tr4.index = tr4.index.astype("int64")
    pts, tov = {}, {}
    for ctx, slugs in _CONTEXTS.items():
        if ctx == "Transition":
            pts[ctx] = tr4["pts"].reindex(base.index).fillna(0.0)
            tov[ctx] = tr4["tov_total"].reindex(base.index).fillna(0.0)
        else:
            pts[ctx] = _sum_pt1b(pt1b, slugs, "pts").reindex(base.index).fillna(0.0)
            tov[ctx] = _sum_pt1b(pt1b, slugs, "scoring_tovs").reindex(base.index).fillna(0.0)
    tov["On-ball"] = tov["On-ball"] + base["ob_playmaking_tovs"]
    tov["Off-ball"] = tov["Off-ball"] + base["cn_playmaking_tovs"]
    pts["Off-ball: Connect"] = pd.Series(0.0, index=base.index)
    tov["Off-ball: Connect"] = base["cn_playmaking_tovs"]
    if "nba_ft__OUTSIDE_FTM" in stg.columns:
        pts["On-ball"] = pts["On-ball"] + stg["nba_ft__OUTSIDE_FTM"].astype(float).fillna(0.0)

    # The box score's assists in every season: NBA.com's passing table (from 2013-14) is the same count but
    # misses a few games for about 60 players a season before 2025-26 (0.3-0.5% short)
    ast = stg["nba_trad__AST"].astype(float).fillna(0.0) if "nba_trad__AST" in stg.columns \
        else pd.Series(0.0, index=base.index)
    # Split assists by passing points (assisted points): on-ball, connective and transition passing.
    pm = pd.DataFrame({"On-ball": base["est_ob_pm_pts"], "Off-ball: Connect": base["est_cn_pm_pts"],
                       "Transition": base["tr_pm_pts"]}).clip(lower=0.0)
    lg = pm.sum() / pm.sum().sum() if pm.sum().sum() > 0 else pd.Series({"On-ball": 1.0, "Off-ball: Connect": 0.0, "Transition": 0.0})
    shr = pm.div(pm.sum(axis=1).where(pm.sum(axis=1) > 0), axis=0)
    shr = shr.apply(lambda c: c.fillna(lg[c.name]))
    ast_ctx = {k: ast * shr[k] for k in pm.columns}
    ast_ctx["Off-ball"] = ast_ctx["Off-ball: Connect"]

    cols: dict[str, pd.Series] = {}

    def add_rates(label: str, raw: pd.Series, mask: pd.Series) -> None:
        for rate, divisor in rates:
            cols[f"{label}/{rate}"] = (raw / divisor).where(mask)

    for ctx in list(_CONTEXTS) + ["Off-ball: Connect"]:
        if ctx != "Off-ball: Connect":
            add_rates(f"{ctx} Points", pts[ctx], has[ctx])
        if ctx in ast_ctx:
            add_rates(f"{ctx} Assists", ast_ctx[ctx], has[ctx])
        add_rates(f"{ctx} Turnovers", tov[ctx], has[ctx])
    # Scoring and Playmaking totals: Playmaking Turnovers are his bad passes (on-ball, connective and
    # transition), Scoring Turnovers the rest of his turnovers in the three contexts
    pm_tov = (base["ob_playmaking_tovs"] + base["cn_playmaking_tovs"]
              + tr4["playmaking_tovs"].reindex(base.index).fillna(0.0))
    all_tov = tov["On-ball"] + tov["Off-ball"] + tov["Transition"]
    add_rates("Scoring Points", pts["On-ball"] + pts["Off-ball"] + pts["Transition"], has["Scoring"])
    add_rates("Scoring Turnovers", all_tov - pm_tov, has["Scoring"])
    add_rates("Playmaking Assists", ast, has["Playmaking"])
    add_rates("Playmaking Turnovers", pm_tov, has["Playmaking"])
    # Makes can't pass attempts (staging keeps them in order; this guards rounding)
    shots = {}
    for slug in dict.fromkeys(sz.SLUGS + [sz.ROLL, sz.POP]):
        a = stg_col(slug, "FGA").fillna(0.0)
        m = stg_col(slug, "FGM").fillna(0.0).clip(upper=a)
        shots[slug] = (a, m, stg_col(slug, "FG3M").fillna(0.0).clip(upper=m))
    for ctx, slugs in _CONTEXTS.items():
        fga = sum(shots[s][0] for s in slugs)
        fgm = sum(shots[s][1] for s in slugs)
        fg3m = sum(shots[s][2] for s in slugs)
        cols[f"{ctx} eFG%"] = ((fgm + 0.5 * fg3m) / fga).where(fga > 0).where(has[ctx])

    # TS% by context
    def box(c: str) -> pd.Series:
        return stg[c].astype(float) if c in stg.columns else pd.Series(float("nan"), index=base.index)
    ftm_box, fta_box = box("nba_trad__FTM"), box("nba_trad__FTA")
    lg_ft = ftm_box.sum() / fta_box.sum() if fta_box.sum() > 0 else 0.75
    ft_pct = (ftm_box / fta_box).where((fta_box > 0) & (ftm_box > 0)).fillna(lg_ft)
    def ft_made(slug: str) -> pd.Series:
        """Free throws made in a play type: its points less 2 x FGM less 3PM."""
        return (stg_col(slug, "PTS").fillna(0.0) - 2 * shots[slug][1] - shots[slug][2]).clip(lower=0.0)
    for ctx, slugs in _CONTEXTS.items():
        p = sum(stg_col(s, "PTS").fillna(0.0) for s in slugs)
        fga = sum(shots[s][0] for s in slugs)
        ftm = sum(ft_made(s) for s in slugs)
        tsa = fga + 0.44 * ftm / ft_pct
        cols[f"{ctx} TS%"] = (p / (2 * tsa)).where(tsa >= MIN_SHOTS).where(has[ctx])
    tsa = box("nba_trad__FGA") + 0.44 * fta_box
    cols["Total TS%"] = (box("nba_trad__PTS") / (2 * tsa)).where(tsa >= MIN_SHOTS)
    # At most 1: a few low-volume players have slightly negative transition scoring plays (their
    # transition turnovers counted as passes exceed NBA.com's transition possessions)
    cols["Transition playmaking ratio"] = (
        (base["tr_pm_plays"] / base["tr_plays"]).where(base["tr_plays"] > 0).clip(upper=1.0).where(has["Transition"])
    )

    # ── Shot zones ───────────────────────────────────────────────────────────
    ztab = sz.context_table(est, _CONTEXTS, min_zone_att=MIN_SHOTS).reindex(base.index)
    print(f"[INFO] Shot zones: estimated for {len(est['att'])} players; {est['short']} description minimums missed by more than half a shot ({est['short_shots']:.0f} shots in all)")

    # Total: his real zone numbers (NBA.com). Before camera tracking (no catch-and-shoot / pull-up numbers)
    # there's no estimate to split zones by play type, so only Total is published.
    share = zin[[f"share_{z}" for z in sz.ZONE_KEYS]]
    share = share.div(share.sum(axis=1).where(share.sum(axis=1) > 0), axis=0)
    no_tracking = zin[[f"{k}_{s}" for k in ("cs", "pu") for s in ("FG2A", "FG3A")]].isna().all().all()
    has_zone = share.notna().all(axis=1) & base.index.isin(est["att"].index)
    has_total = share.notna().all(axis=1) & (has_zone | no_tracking)
    zfga = {bz: box(f"nba_zone__FGA_{bz}") for bz in sz.ZONE_KEYS}
    for z, bz in zip(sz.ZONES, sz.ZONE_KEYS):
        cols[f"Total {z} shot share"] = share[f"share_{bz}"].where(has_total)
        fg = zin[f"fg_{bz}"] * (1.5 if z == "3PT" else 1.0)
        cols[f"Total {z} eFG%"] = fg.where(zfga[bz] >= MIN_SHOTS).where(has_total)
    for ctx in _CONTEXTS:
        for z in sz.ZONES:
            for kind in ("shot share", "eFG%"):
                c = f"{ctx} {z} {kind}"
                cols[c] = ztab[c].where(has[ctx]).where(has_zone)

    # ── Shot chart file ──────────────────────────────────────────────────────
    if chart is not None:
        # Total: his real attempts by zone; catch-and-shoot share from the estimate over all play types
        ttab = sz.context_table(est, {"Total": list(sz.SLUGS)}, min_zone_att=MIN_SHOTS).reindex(base.index)
        for z, bz in zip(sz.ZONES, sz.ZONE_KEYS):
            chart[f"Total {z} FGA"] = zfga[bz].where(has_total)
        for z in _CS_ZONES:
            chart[f"Total {z} catch-and-shoot %"] = ttab[f"Total {z} catch-and-shoot share"].where(has_zone)
        for ctx in _CONTEXTS:
            ok = has[ctx] & has_zone
            for z in sz.ZONES:
                chart[f"{ctx} {z} FGA"] = ztab[f"{ctx} {z} FGA"].where(ok)
            for z in _CS_ZONES:
                chart[f"{ctx} {z} catch-and-shoot %"] = ztab[f"{ctx} {z} catch-and-shoot share"].where(ok)
        # Season FGA over all zones: real (box score for Total, play-type totals for the rest). eFG% for
        # contexts is in the season CSV ({context} eFG%); Total and play types get theirs here.
        fga_box = box("nba_trad__FGA")
        chart["Total FGA"] = fga_box
        chart["Total eFG%"] = ((box("nba_trad__FGM") + 0.5 * box("nba_trad__FG3M")) / fga_box
                               ).where(fga_box >= MIN_SHOTS)
        for ctx, slugs in _CONTEXTS.items():
            chart[f"{ctx} FGA"] = sum(shots[s][0] for s in slugs).where(has[ctx])
        for slug, lab in _PLAYTYPE_LABELS.items():
            a, m, m3 = shots[slug]
            chart[f"{lab} FGA"] = a
            chart[f"{lab} eFG%"] = ((m + 0.5 * m3) / a).where(a >= MIN_SHOTS)
        # FG% (blank under MIN_SHOTS attempts) and free-throw attempts: Total from the box score; contexts
        # and play types from their makes, and their free throws made over his season FT% (as for TS%).
        # Technical free throws are in no play type, so the contexts' attempts don't add up to Total's.
        chart["Total FG%"] = (box("nba_trad__FGM") / fga_box).where(fga_box >= MIN_SHOTS)
        chart["Total FTA"] = fta_box
        chart["Total FT%"] = (ftm_box / fta_box).where(fta_box >= MIN_SHOTS)
        groups = {**{ctx: slugs for ctx, slugs in _CONTEXTS.items()},
                  **{lab: [slug] for slug, lab in _PLAYTYPE_LABELS.items()}}
        for name, slugs in groups.items():
            a = sum(shots[s][0] for s in slugs)
            fg = (sum(shots[s][1] for s in slugs) / a).where(a >= MIN_SHOTS)
            fta = sum(ft_made(s) for s in slugs) / ft_pct
            if name in _CONTEXTS:
                fg, fta = fg.where(has[name]), fta.where(has[name])
            chart[f"{name} FG%"] = fg
            chart[f"{name} FTA"] = fta
        # 3PT FG%: the 3PT zone's eFG% / 1.5 (the shot table shows FG% by zone; for twos it's eFG%)
        chart["Total 3PT FG%"] = cols["Total 3PT eFG%"] / 1.5
        for ctx in _CONTEXTS:
            chart[f"{ctx} 3PT FG%"] = cols[f"{ctx} 3PT eFG%"] / 1.5
        ptab = sz.context_table(est, {lab: [s] for s, lab in _PLAYTYPE_LABELS.items()},
                                min_zone_att=MIN_SHOTS).reindex(base.index)
        for lab in _PLAYTYPE_LABELS.values():
            for z in sz.ZONES:
                chart[f"{lab} {z} FGA"] = ptab[f"{lab} {z} FGA"].where(has_zone)
            for z in sz.ZONES:
                chart[f"{lab} {z} eFG%"] = ptab[f"{lab} {z} eFG%"].where(has_zone)
            chart[f"{lab} 3PT FG%"] = chart[f"{lab} 3PT eFG%"] / 1.5
    return cols


def phase6_assemble(
    pt1b: dict[str, pd.DataFrame],
    pt3b: pd.DataFrame,
    pt4: pd.DataFrame,
    df_stg: pd.DataFrame,
    season: str,
    cfg: dict,
    season_type: str = "RS",
    chart_out: dict | None = None,
) -> pd.DataFrame:
    """
    Phase 6: Assemble the final season CSV.

    Joins all phase outputs into one row per player with PC/Plays/PC
    for every category in /g, /36, /75 formats, plus aggregates,
    the on-ball volume part, creation usage, and Has data? flags.

    Args:
        pt1b:        Phase 1b DataFrames keyed by slug.
        pt3b:        Phase 3b DataFrame (est_hc_pm_plays_final, est_hc_pm_pts,
                     hc_playmaking_pab, total_playmaking_plays, est_tr_pm_pts).
        pt4:         Phase 4 DataFrame (scoring_points_created, transition_prf,
                     total_plays, playmaking_points_created, scoring_plays).
        df_stg:      Staging DataFrame (Player, PLAYER_ID, nba_trad__GP,
                     nba_trad__MIN, pbp__OffPoss, nba_trad__TEAM_ABBREVIATION, teams,
                     nba_trad__FGA/FTA/TOV, nba_pt_*__POSS).
        season:      Season string, e.g. "2024-25".
        cfg:         Config dict (OB_VOLUME_CURVE, OB_VOLUME_SHARE).
        season_type: "RS" or "Playoffs".
        chart_out:   if given, chart_out["df"] is set to the shot chart table (same rows and key columns).

    Returns:
        DataFrame with all final output columns, one row per player.
        Players are included if they appear in at least one data source.
    """
    # ── Player base: unique PLAYER_ID → Player, Team, GP, Min, Poss ──────────
    base = (
        df_stg[["PLAYER_ID", "Player",
                "nba_trad__GP", "nba_trad__MIN", "pbp__OffPoss",
                "nba_trad__TEAM_ABBREVIATION", "teams"]]
        .dropna(subset=["PLAYER_ID"])
        .drop_duplicates(subset=["PLAYER_ID"])
        .set_index("PLAYER_ID")
        .copy()
    )
    base.rename(columns={
        "nba_trad__GP":               "gp",
        "nba_trad__MIN":              "min",
        "pbp__OffPoss":               "poss",
        "nba_trad__TEAM_ABBREVIATION": "team",
    }, inplace=True)

    gp   = base["gp"]
    mins = base["min"]
    poss = base["poss"]

    # ── Shot zones, and Roll/Pop split into rolls (Crash) and pops (Space) ──────
    stg1 = df_stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    stg1.index = stg1.index.astype("int64")
    stg1 = stg1.reindex(base.index)
    raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season,
                           "regular" if season_type == "RS" else "playoffs")
    zin, est, est_rp = zone_estimate(stg1, raw_dir)
    pt1b = dict(pt1b)
    if "prrollman" in pt1b:
        pt1b[sz.ROLL], pt1b[sz.POP], rp_shots = roll_pop_parts(pt1b["prrollman"], est_rp, zin, stg1, cfg)
        key = pd.to_numeric(df_stg["PLAYER_ID"], errors="coerce")
        add = pd.DataFrame({c: key.map(rp_shots[c]) for c in rp_shots.columns}, index=df_stg.index)
        df_stg = pd.concat([df_stg.drop(columns=add.columns, errors="ignore"), add], axis=1)

    # ── Per-category raw totals ───────────────────────────────────────────────
    # On-ball scoring component (Phase 1b)
    ob_pts    = _sum_pt1b(pt1b, _ON_BALL_SLUGS, "pts")
    ob_plays  = _sum_pt1b(pt1b, _ON_BALL_SLUGS, "scoring_plays")
    ob_pab    = _sum_pt1b(pt1b, _ON_BALL_SLUGS, "pab")

    # On-ball: add on-ball passing (out of his isolation, pick-and-roll and post-ups) from Phase 3b
    pm3 = pt3b.set_index("PLAYER_ID")[
        ["est_hc_pm_plays_final", "est_hc_pm_pts", "hc_playmaking_pab",
         "total_playmaking_plays", "est_tr_pm_pts", "hc_playmaking_tovs",
         "est_ob_pm_plays", "est_ob_pm_pts", "ob_playmaking_pab", "ob_playmaking_tovs",
         "est_cn_pm_plays", "est_cn_pm_pts", "cn_playmaking_pab", "cn_playmaking_tovs"]
    ]
    base = base.join(pm3, how="left")
    base[pm3.columns] = base[pm3.columns].fillna(0.0)

    base["ob_prf"]   = ob_pts.reindex(base.index).fillna(0.0) + base["est_ob_pm_pts"]
    base["ob_plays"] = ob_plays.reindex(base.index).fillna(0.0) + base["est_ob_pm_plays"]
    base["ob_pc"]    = ob_pab.reindex(base.index).fillna(0.0) + base["ob_playmaking_pab"]

    # Off-ball: Connect (connective passing: every other half-court pass, an off-ball play type)
    base["cn_prf"]   = base["est_cn_pm_pts"]
    base["cn_plays"] = base["est_cn_pm_plays"]
    base["cn_pc"]    = base["cn_playmaking_pab"]


    # Off-ball: Space
    base["sp_prf"]   = _sum_pt1b(pt1b, _SPACE_SLUGS, "pts").reindex(base.index).fillna(0.0)
    base["sp_plays"] = _sum_pt1b(pt1b, _SPACE_SLUGS, "scoring_plays").reindex(base.index).fillna(0.0)
    base["sp_pc"]    = _sum_pt1b(pt1b, _SPACE_SLUGS, "pab").reindex(base.index).fillna(0.0)

    # Off-ball: Crash
    base["cr_prf"]   = _sum_pt1b(pt1b, _CRASH_SLUGS, "pts").reindex(base.index).fillna(0.0)
    base["cr_plays"] = _sum_pt1b(pt1b, _CRASH_SLUGS, "scoring_plays").reindex(base.index).fillna(0.0)
    base["cr_pc"]    = _sum_pt1b(pt1b, _CRASH_SLUGS, "pab").reindex(base.index).fillna(0.0)

    # Transition (Phase 4)
    tr4 = pt4.set_index("PLAYER_ID")[
        ["transition_prf", "total_plays", "scoring_points_created",
         "playmaking_points_created", "scoring_plays",
         "scoring_prf_w_tov", "pts", "playmaking_plays", "playmaking_pts"]
    ].rename(columns={
        "scoring_points_created":    "tr_sc_pc",
        "playmaking_points_created": "tr_pm_pc",
        "scoring_plays":             "tr_scoring_plays",
        "transition_prf":            "tr_prf",
        "total_plays":               "tr_plays",
        "scoring_prf_w_tov":         "tr_scoring_prf",
        "pts":                       "tr_pts",
        "playmaking_plays":          "tr_pm_plays",
        "playmaking_pts":            "tr_pm_pts",
    })
    base = base.join(tr4, how="left")
    for c in tr4.columns:
        base[c] = base[c].fillna(0.0)

    # Has data? flags (player appears in at least one slug of the category). Every player in the
    # game log has every play type (NBA.com's rows, kept or filled: scripts/stage/fill_playtypes.py).
    def has_any(slugs: list[str]) -> pd.Series:
        pids = set()
        for s in slugs:
            if s in pt1b:
                pids.update(pt1b[s]["PLAYER_ID"].astype(int).tolist())
        return pd.Series(base.index.isin(pids), index=base.index)

    # On-ball includes on-ball passing, so a player with on-ball passing plays but no on-ball
    # scoring row still has on-ball data.
    has_ob  = has_any(_ON_BALL_SLUGS) | (base["est_ob_pm_plays"] > 0)
    # Connective passing: anyone with connective plays, or with a volume part for missing ones
    has_cn  = (base["est_cn_pm_plays"] > 0) | (base["cn_pc"].abs() > 0)
    # Passing: anyone with playmaking plays (half court or transition)
    has_pass = base["total_playmaking_plays"] > 0
    has_sp  = has_any(_SPACE_SLUGS)
    has_cr  = has_any(_CRASH_SLUGS)
    has_tr  = base.index.isin(pt4["PLAYER_ID"].astype(int).tolist())
    has_tr  = pd.Series(has_tr, index=base.index)

    # ── On-ball volume part (onball_volume.py) ───────────────────────────────
    # Everyone with possessions who appears in a category gets one.
    ob_sc_plays = ob_plays.reindex(base.index).fillna(0.0)
    vol_ok = (has_ob | has_sp | has_cr | has_cn | has_tr) & (poss.fillna(0.0) > 0)
    vol, vol_info = ov.onball_volume(base["ob_plays"], poss, vol_ok, cfg)
    print(f"[INFO] On-ball volume part: equal share {vol_info['E']:.2f} per 75, {vol_info['players']} players, "
          f"centring {vol_info['centring']:+.3f} per 75")
    has_ob = has_ob | vol_ok
    # Split between on-ball scoring and playmaking by his share of on-ball plays (league share if none)
    lg_sc_share = ob_sc_plays.sum() / base["ob_plays"].sum()
    sc_share = (ob_sc_plays / base["ob_plays"].where(base["ob_plays"] > 0)).fillna(lg_sc_share)
    base["vol_sc"] = vol["vol_total"] * sc_share
    base["vol_pm"] = vol["vol_total"] - base["vol_sc"]
    base["ob_pc"] = base["ob_pc"] + vol["vol_total"]

    has_any_cat = has_ob | has_sp | has_cr | has_cn | has_tr
    has_offb = has_sp | has_cr | has_cn
    has_all_cat = has_ob & has_sp & has_cr & has_tr


    # ── Aggregates ────────────────────────────────────────────────────────────
    # Total (all categories)
    # Off-ball (Space + Crash + Connect)
    base["offb_prf"]   = base["sp_prf"]  + base["cr_prf"]  + base["cn_prf"]
    base["offb_plays"] = base["sp_plays"] + base["cr_plays"] + base["cn_plays"]
    base["offb_pc"]    = base["sp_pc"]   + base["cr_pc"]   + base["cn_pc"]

    # Half court (On-ball + Off-ball)
    base["hc_prf"]   = base["ob_prf"]   + base["offb_prf"]
    base["hc_plays"] = base["ob_plays"] + base["offb_plays"]
    base["hc_pc"]    = base["ob_pc"]    + base["offb_pc"]

    # Total (all categories)
    base["tr_pc"]     = base["tr_sc_pc"] + base["tr_pm_pc"]
    base["tot_prf"]   = base["hc_prf"]   + base["tr_prf"]
    base["tot_plays"] = base["hc_plays"] + base["tr_plays"]
    base["tot_pc"]    = base["hc_pc"]    + base["tr_pc"]

    # Scoring (all 10 non-TR pt1b + transition scoring)
    all_pts    = _sum_pt1b(pt1b, _ALL_SCORING_SLUGS, "pts")
    all_splays = _sum_pt1b(pt1b, _ALL_SCORING_SLUGS, "scoring_plays")
    all_pab    = _sum_pt1b(pt1b, _ALL_SCORING_SLUGS, "pab")
    base["sc_prf"]   = all_pts.reindex(base.index).fillna(0.0) + base["tr_pts"]
    base["sc_plays"] = all_splays.reindex(base.index).fillna(0.0) + base["tr_scoring_plays"]
    base["sc_pc"]    = all_pab.reindex(base.index).fillna(0.0) + base["tr_sc_pc"] + base["vol_sc"]

    # Playmaking
    # Half-court playmaking plus the transition playmaking counted in Phase 4 (a player with no
    # transition row has none there), so playmaking PRF and plays match playmaking PC.
    base["pm_prf"]   = base["est_hc_pm_pts"] + base["tr_pm_pts"]
    base["pm_plays"] = base["est_hc_pm_plays_final"] + base["tr_pm_plays"]
    base["pm_pc"]    = base["hc_playmaking_pab"] + base["tr_pm_pc"] + base["vol_pm"]

    # ── Compute /g, /36, /75 for each category ────────────────────────────────
    def cat_cols(prefix: str, prf_raw: str, plays_raw: str, pc_raw: str,
                 has_mask: pd.Series) -> dict:
        """Build {col_name: Series} for one category's rate columns.

        Column order matches the known-good CSV:
            PC/g, PC/36, PC/75, Plays/g, Plays/36, Plays/75,
            rORTG, rPC/g, rPC/36, rPC/75
        """
        rates = [("g", gp), ("36", mins.clip(lower=1e-9) / 36),
                 ("75", poss.clip(lower=1e-9) / 75)]
        out = {}
        for rate, divisor in rates:
            out[f"{prefix} PC/{rate}"] = (base[prf_raw] / divisor).where(has_mask)
        for rate, divisor in rates:
            out[f"{prefix} Plays/{rate}"] = (base[plays_raw] / divisor).where(has_mask)
        out[f"{prefix} rORTG"] = (
            (100 * base[pc_raw] / base[plays_raw])
            .replace([float("inf"), float("-inf")], float("nan"))
            .where(base[plays_raw] >= MIN_PLAYS_RORTG)
            .where(has_mask)
        )
        for rate, divisor in rates:
            out[f"{prefix} rPC/{rate}"] = (base[pc_raw] / divisor).where(has_mask)
        return out

    # Individual playtype flags: an NBA.com row for the play type (filled play types don't count)
    def has_row(slug: str) -> pd.Series:
        t = pt1b.get(slug)
        if t is None:
            return pd.Series(False, index=base.index)
        if "listed" in t.columns:
            t = t[t["listed"].astype(bool)]
        return pd.Series(base.index.isin(t["PLAYER_ID"].astype(int).tolist()), index=base.index)

    has_iso   = has_row("iso")
    has_pnrbh = has_row("prballhandler")
    has_post  = has_row("postup")
    has_misc  = has_row("misc")
    has_rrp   = has_row("prrollman")
    has_ho    = has_row("handoff")
    has_su    = has_row("spotup")
    has_os    = has_row("offscreen")
    has_cut   = has_row("cut")
    has_putb  = has_row("offrebound")

    # Build output dict
    cols: dict[str, pd.Series] = {}

    # Identity
    cols["Player"]       = base["Player"]
    cols["Year"]         = season
    cols["Season type"]  = season_type
    cols["Tm"]           = base["team"]      # his latest team
    cols["Teams"]        = base["teams"]     # every team he played for, in order ("CHI/SAC")
    cols["Games"]        = gp
    cols["Minutes"]      = mins
    cols["Possessions"]  = poss
    cols["Years experience"] = float("nan")

    # Category PC/Plays/rPC/rORTG
    cols.update(cat_cols("On-ball",          "ob_prf",   "ob_plays",  "ob_pc",   has_ob))
    cols.update(cat_cols("Off-ball: Space",   "sp_prf",   "sp_plays",  "sp_pc",   has_sp))
    cols.update(cat_cols("Off-ball: Crash",   "cr_prf",   "cr_plays",  "cr_pc",   has_cr))
    cols.update(cat_cols("Off-ball: Connect", "cn_prf",   "cn_plays",  "cn_pc",   has_cn))
    cols.update(cat_cols("Transition",        "tr_prf",   "tr_plays",  "tr_pc",         has_tr))
    cols.update(cat_cols("Total",             "tot_prf",  "tot_plays", "tot_pc",  has_any_cat))

    # Scoring and Playmaking aggregates
    cols.update(cat_cols("Scoring",    "sc_prf",   "sc_plays", "sc_pc",   has_any_cat))
    cols.update(cat_cols("Playmaking", "pm_prf",   "pm_plays", "pm_pc",   has_ob | has_tr))

    # % Playmaking
    cols["% Playmaking"] = (
        (base["pm_plays"] / base["tot_plays"])
        .replace([float("inf"), float("-inf")], float("nan"))
        .where(base["tot_plays"] > 0)
        .where(has_any_cat)
    )

    # Half court
    cols.update(cat_cols("Half court", "hc_prf", "hc_plays", "hc_pc", has_ob | has_offb))

    # Off-ball
    cols.update(cat_cols("Off-ball", "offb_prf", "offb_plays", "offb_pc", has_offb))

    # Creation usage
    tot_plays_g = (base["tot_plays"] / gp).where(has_any_cat)
    ob_plays_g  = (base["ob_plays"]  / gp).where(has_ob)
    offb_plays_g = (base["offb_plays"] / gp).where(has_offb)
    tr_plays_g  = (base["tr_plays"]  / gp).where(has_tr)
    cols["Total creation usage"]      = (tot_plays_g  * gp / poss.clip(lower=1e-9)).where(has_any_cat)
    cols["On-ball creation usage"]    = (ob_plays_g   * gp / poss.clip(lower=1e-9)).where(has_ob)
    cols["Off-ball creation usage"]   = (offb_plays_g * gp / poss.clip(lower=1e-9)).where(has_offb)
    cols["Transition creation usage"] = (tr_plays_g   * gp / poss.clip(lower=1e-9)).where(has_tr)
    for label, plays_raw, mask in (("Off-ball: Space", "sp_plays", has_sp),
                                   ("Off-ball: Crash", "cr_plays", has_cr), ("Off-ball: Connect", "cn_plays", has_cn),
                                   ("Scoring", "sc_plays", has_any_cat),
                                   ("Playmaking", "pm_plays", has_ob | has_tr)):
        cols[f"{label} creation usage"] = (base[plays_raw] / poss.clip(lower=1e-9)).where(mask)
    ob_plays_36 = (base["ob_plays"] / mins.clip(lower=1e-9) * 36).where(has_ob)
    cols["On-ball share"] = (ob_plays_36 / ((36 / 48) * 90)).where(has_ob)

    # On-ball playmaking ratio
    cols["On-ball playmaking ratio"] = (
        (base["est_ob_pm_plays"] / base["ob_plays"])
        .replace([float("inf"), float("-inf")], float("nan"))
        .where(base["ob_plays"] > 0)
        .where(has_ob)
    )

    # On-ball Scoring / Playmaking decomposition
    ob_sc_pab = ob_pab.reindex(base.index).fillna(0.0) + base["vol_sc"]
    ob_pm_pab = base["ob_playmaking_pab"] + base["vol_pm"]
    _ob_rates = [("g", gp), ("36", mins.clip(lower=1e-9) / 36),
                 ("75", poss.clip(lower=1e-9) / 75)]
    for rate, divisor in _ob_rates:
        cols[f"On-ball Scoring rPC/{rate}"] = (ob_sc_pab / divisor).where(has_ob)
    for rate, divisor in _ob_rates:
        cols[f"On-ball Playmaking rPC/{rate}"] = (ob_pm_pab / divisor).where(has_ob)

    # Scoring and playmaking parts of On-ball and Transition, and Off-ball's scoring part: PC, rPC
    # (On-ball's are above), rORTG and creation usage. Each part's plays: On-ball scoring = his on-ball play
    # types, playmaking = his on-ball passing plays; Transition the same split from Phase 4; Off-ball
    # Scoring = Space + Crash (Off-ball less Off-ball: Connect, which is all passing).
    has_offsc = has_sp | has_cr
    parts = [
        ("On-ball Scoring",       ob_pts.reindex(base.index).fillna(0.0), ob_sc_plays,
         ob_sc_pab, has_ob),
        ("On-ball Playmaking",    base["est_ob_pm_pts"], base["est_ob_pm_plays"], ob_pm_pab, has_ob),
        ("Transition Scoring",    base["tr_pts"], base["tr_scoring_plays"], base["tr_sc_pc"], has_tr),
        ("Transition Playmaking", base["tr_pm_pts"], base["tr_pm_plays"], base["tr_pm_pc"], has_tr),
        ("Off-ball Scoring",      base["sp_prf"] + base["cr_prf"], base["sp_plays"] + base["cr_plays"],
         base["sp_pc"] + base["cr_pc"], has_offsc),
    ]
    for label, prf, plays, pc, mask in parts:
        for rate, divisor in _ob_rates:
            cols[f"{label} PC/{rate}"] = (prf / divisor).where(mask)
        if not label.startswith("On-ball"):
            for rate, divisor in _ob_rates:
                cols[f"{label} rPC/{rate}"] = (pc / divisor).where(mask)
        cols[f"{label} rORTG"] = (
            (100 * pc / plays).replace([float("inf"), float("-inf")], float("nan"))
            .where(plays >= MIN_PLAYS_RORTG).where(mask)
        )
        cols[f"{label} creation usage"] = (plays / poss.clip(lower=1e-9)).where(mask)
        if label.endswith("Playmaking") or label == "Off-ball Scoring":
            for rate, divisor in _ob_rates:
                cols[f"{label} Plays/{rate}"] = (plays / divisor).where(mask)

    # What drives rPC: rTS, rPE, rTOV and rPlays
    cols.update(driver_columns(pt1b, pt3b, pt4, base["vol_sc"], base["vol_pm"], vol_info["E"], poss, gp, mins, {
        "Total": has_any_cat, "On-ball": has_ob, "Off-ball": has_offb, "Off-ball: Space": has_sp,
        "Off-ball: Crash": has_cr, "Off-ball: Connect": has_cn, "Transition": has_tr,
        "Scoring": has_any_cat, "Playmaking": has_ob | has_tr}, cfg))

    # Box-score stats, eFG%, TS% and shot zones by context
    chart: dict[str, pd.Series] | None = {} if chart_out is not None else None
    cols.update(context_detail_columns(base, df_stg, pt1b, pt4, {
        "On-ball": has_ob, "Off-ball": has_offb,
        "Off-ball: Space": has_sp, "Off-ball: Crash": has_cr, "Off-ball: Connect": has_cn,
        "Transition": has_tr, "Scoring": has_any_cat, "Playmaking": has_ob | has_tr}, zin, est, chart=chart))
    if chart_out is not None:
        keys = {k: cols[k] for k in ("Player", "Year", "Season type", "Tm")}
        chart_out["df"] = pd.DataFrame({**keys, **chart})

    # Has data? flags
    cols["Has data? All"]             = has_all_cat
    cols["Has data? Any category"]    = has_any_cat
    cols["Has data? ISO"]             = has_iso
    cols["Has data? PNRBH"]           = has_pnrbh
    cols["Has data? Post-Up"]         = has_post
    cols["Has data? Misc"]            = has_misc
    cols["Has data? On-ball"]         = has_ob
    cols["Has data? Passing"]         = has_pass
    cols["Has data? Roll and Pop"]    = has_rrp
    cols["Has data? Handoff"]         = has_ho
    cols["Has data? Spot-Up"]         = has_su
    cols["Has data? Off Screen"]      = has_os
    cols["Has data? Off-ball: Space"] = has_sp
    cols["Has data? Open Rim"]        = has_cut
    cols["Has data? Putbacks"]        = has_putb
    cols["Has data? Off-ball: Crash"] = has_cr
    cols["Has data? Off-ball: Connect"] = has_cn
    cols["Has data? Transition"]      = has_tr

    # Share of the player's play-type plays given above NBA.com's 10-play line when staging filled
    # the play types it doesn't list (a traded player's missing stint, or a row NBA.com dropped).
    est = (df_stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["nba_pt__EST_SHARE"]
           if "nba_pt__EST_SHARE" in df_stg.columns else pd.Series(dtype=float))
    cols["Estimated play-type share"] = est.reindex(base.index).fillna(0.0)

    return pd.DataFrame(cols)


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--season",      required=True, help='e.g. "2024-25"')
    parser.add_argument("--season-type", required=True, help='e.g. "Regular Season"')
    parser.add_argument("--output",      default=None,
                        help="Override output CSV path (default: assets/data/season/league-table-20YY.csv)")
    parser.add_argument("--shot-chart-output", default=None,
                        help="Override shot chart CSV path (default: assets/data/shot-chart/shot-chart-20YY.csv)")
    parser.add_argument("--baseline", choices=["league", "title"], default="league",
                        help="title: every baseline as for a title winner's players (title_baseline.py; regular "
                             "season only), written to assets/data/season-title/league-table-20YY.csv with the "
                             "Ceiling factor. Needs the league baseline's file for the season (--league-input)")
    parser.add_argument("--league-input", default=None,
                        help="With --baseline title: the season's league-baseline CSV (default: "
                             "assets/data/season/league-table-20YY.csv)")
    args = parser.parse_args()

    season           = args.season
    season_type      = args.season_type
    season_type_slug = "regular" if season_type == "Regular Season" else "playoffs"
    title            = args.baseline == "title"
    if title and season_type_slug != "regular":
        raise SystemExit("--baseline title is for the regular season only")

    staging_path = os.path.join(REPO_ROOT, "assets", "data", "staging",
                                f"{season}__{season_type_slug}.parquet")
    avg_path = os.path.join(REPO_ROOT, "assets", "data", "raw",
                            season, season_type_slug, "pbp_league_averages.json")
    # The playoffs use the regular season's share of assisted points within one dribble
    pct_ast_path = os.path.join(REPO_ROOT, "assets", "data", "raw",
                                season, "regular", "pct_ast_pts_in_pa.json")
    pos_path = os.path.join(REPO_ROOT, "assets", "data", "raw",
                            season, season_type_slug, "bbref_positions.parquet")
    sq_path = os.path.join(REPO_ROOT, "assets", "data", "raw",
                           season, season_type_slug, "nba_shot_quality.parquet")

    if not os.path.exists(staging_path):
        raise FileNotFoundError(f"Missing staging file: {staging_path}. Run build_stage_season.py first.")
    if not os.path.exists(avg_path):
        raise FileNotFoundError(f"Missing league averages file: {avg_path}. Run scripts/ingest/nba_pbp_league_averages.py first.")
    if not os.path.exists(pct_ast_path):
        raise FileNotFoundError(
            f"Missing PCT_AST_PTS_IN_PA file: {pct_ast_path}. "
            f"Run scripts/calculate/compute_pct_ast_pts.py first."
        )
    if not os.path.exists(pos_path):
        raise FileNotFoundError(f"Missing position file: {pos_path}. Run scripts/ingest/bbref_positions.py first.")

    print(f"[INFO] Loading staging: {staging_path}")
    df = pd.read_parquet(staging_path)
    print(f"[INFO] Staging shape: {df.shape[0]} rows × {df.shape[1]} cols")
    teams = teams_played_for(os.path.join(REPO_ROOT, "assets", "data", "raw", season, season_type_slug))
    team = teams.str.split("/").str[-1]
    pid = df["PLAYER_ID"].astype("Int64")
    moved = pid.map(team).notna() & (pid.map(team) != df["nba_trad__TEAM_ABBREVIATION"])
    df["nba_trad__TEAM_ABBREVIATION"] = pid.map(team).fillna(df["nba_trad__TEAM_ABBREVIATION"])
    df["teams"] = pid.map(teams).fillna(df["nba_trad__TEAM_ABBREVIATION"])
    if moved.any():
        print(f"[INFO] Team from the game log for {int(moved.sum())} players whose season totals give another team")

    import json as _json
    with open(pct_ast_path, encoding="utf-8") as _f:
        _pct_ast_data = _json.load(_f)
    pct_ast_pts_in_pa = _pct_ast_data["values"]["PCT_AST_PTS_IN_PA"]

    cfg = build_config(avg_path)
    passing_config(cfg, season, pct_ast_pts_in_pa, df if season_type_slug == "regular" else None)
    print(f"[INFO] Free throws in passing: {cfg['PTS_PER_FT_TRIP']:.3f} points per trip, "
          f"{cfg['PTS_PER_AND1_FT']:.3f} per and-one free throw; one-dribble share "
          f"{pct_ast_pts_in_pa:.4f} of assist points = {cfg['PCT_AST_PTS_IN_PA']:.4f} of made-shot points")
    playoffs = season_type_slug == "playoffs"
    rs_rates = None
    if playoffs:
        rs_rates = load_regular_rates(season)
        cfg["RS_RATES"] = rs_rates
        cfg["OPP_FACTOR"] = opponent_factor(os.path.join(REPO_ROOT, "assets", "data", "raw", season, "playoffs"))
        of = cfg["OPP_FACTOR"]
        print(f"[INFO] Playoffs: regular-season rates for {len(rs_rates)} players; opponent factor "
              f"{of.min():.3f} to {of.max():.3f} ({len(of)} players)")
    print(f"[INFO] LG_HC_PPP={cfg['LG_HC_PPP']:.4f}  TOV_PENALTY={cfg['TOV_PENALTY']:.4f}")
    print(f"[INFO] PCT_AST_PTS_IN_PA={cfg['PCT_AST_PTS_IN_PA']:.4f}")

    # ScoringShareOfTOV
    df = compute_scoring_share_of_tov(df)
    if playoffs:   # his regular-season split of turnovers (his playoff split where he has none)
        df["ScoringShareOfTOV"] = (df["PLAYER_ID"].astype("int64").map(rs_rates["scoring_share_of_tov"])
                                   .fillna(df["ScoringShareOfTOV"]))

    # Phase 1a
    print("[INFO] Running Phase 1a...")
    pt1a: dict[str, pd.DataFrame] = {}
    for pt in PLAYTYPES:
        result = phase1a_playtype(df, pt["slug"])
        pt1a[pt["slug"]] = result
        print(f"[OK]   {pt['name']:14s} ({pt['slug']}): {len(result)} players")

    print("[OK] Phase 1a complete.")

    # Phase 2
    print("[INFO] Running Phase 2 (Transition)...")
    pt2, tr_agg = phase2_transition(df, cfg)
    if playoffs:   # how much a transition pass is worth relative to a half-court pass: regular season
        tr_agg["TR_PPP_RATIO"] = float(rs_rates["TR_PPP_RATIO"].iloc[0])
    print(f"[OK]   Transition: {len(pt2)} players")
    print(f"[OK]   TR_AVG_PPP={tr_agg['TR_AVG_PPP']:.4f} (pts/poss)  "
          f"TR_PPP_RATIO={tr_agg['TR_PPP_RATIO']:.4f}")
    print("[OK] Phase 2 complete.")

    # Phase 3a (from XFG_FIRST_SEASON on, padded PPPA pulls toward each passer's shot quality)
    print("[INFO] Running Phase 3a (Passing)...")
    shot_q = None
    sq_split = None
    if season >= cfg["XFG_FIRST_SEASON"]:
        shots = sq.load_shot_quality(sq_path)
        parts = None
        if playoffs:   # each player's regular-season passer and shooter parts, not refitted
            parts = (rs_rates["passer_part"].dropna(), rs_rates["shooter_part"].dropna())
        sq_split = pss.split(shots, cfg, parts=parts)
        si = sq_split["info"]
        print(f"[OK]   Passer/shooter split of shot quality: {si['makes']} assisted makes; "
              f"SD {si['sd_from_passers']:.2f} pts from passers per shooter, "
              f"{si['sd_shooters_part']:.2f} pts from shooters per passer")
        shot_q = sq.shot_quality_estimate(
            shots, cfg, shooters_part=sq_split["shooters_part"],
            prior=rs_rates["sq_estimate"].dropna() if playoffs else None)   # playoffs: from his regular season
        print(f"[OK]   Shot quality estimates for {len(shot_q[0])} passers "
              f"(padding {cfg['XFG_PADDING_VOLUME']} plays toward each passer's estimate)")
    pt3a, agg3a = phase3a_passing(df, pt1a, pt2, cfg, shot_quality=shot_q)
    if not playoffs and not title:
        print(f"[OK]   Written: {write_regular_rates(season, df, pt3a, agg3a, tr_agg, shot_q, sq_split)}")
    print(f"[OK]   Phase 3a: {len(pt3a)} players")
    print(f"[OK]   LG_AVG_PPPA            = {agg3a['LG_AVG_PPPA']:.4f}")
    rr = agg3a["RECEIVER_TOV_RATE"]
    print(f"[OK]   Receiver turnovers per completed pass: on-ball {rr['onball']:.4f}, connective "
          f"{rr['connective']:.4f}, transition {rr['transition']:.4f}")
    print("[OK] Phase 3a complete.")

    # Phase 3b — HC/TR playmaking split, on-ball averages, HC Playmaking PAB
    print("[INFO] Running Phase 3b (HC Playmaking)...")
    pt3b = phase3b_passing(pt3a, tr_agg["TR_PPP_RATIO"], cfg, agg3a["CN_PPP_RATIO"])
    sp_tot = pt3b[["est_ob_pm_plays", "est_cn_pm_plays", "est_tr_pm_plays"]].sum()
    print(f"[OK]   Passing plays: {sp_tot.iloc[0]:.0f} on-ball, {sp_tot.iloc[1]:.0f} connective, "
          f"{sp_tot.iloc[2]:.0f} transition; connective passes worth {agg3a['CN_PPP_RATIO']:.3f} on-ball passes")
    ob = onball_averages(pt1a, pt3b, cfg)
    if title:
        ob = tb.onball(ob)
        raw_dir = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
        weights = tb.player_weights(df.set_index(df["PLAYER_ID"].astype("int64"))["nba_trad__TEAM_ABBREVIATION"],
                                    df.set_index(df["PLAYER_ID"].astype("int64"))["pbp__OffPoss"],
                                    tb.team_net_ratings(raw_dir))
        tb.onball_config(cfg, weights)
        cfg["TITLE_D"] = {"onball": tb.T["OB_SHIFT"], **tb.T["D"]}
        print(f"[INFO] Title baseline: on-ball average {tb.T['OB_SHIFT']:+.4f}, netting weights for "
              f"{int((weights > 0).sum())} players")
    print(f"[OK]   On-ball average: {ob['OB_AVG_PPP']:.4f} pts/play, TOV rate {ob['OB_TOV_RATE']:.4f}, "
          f"net {ob['OB_NET_PPP']:.4f}")
    pt3b = hc_playmaking_pab(pt3b, ob, cfg)
    pab_range = pt3b["hc_playmaking_pab"]
    print(f"[OK]   Phase 3b: {len(pt3b)} players  "
          f"HC PM PAB range [{pab_range.min():.1f}, {pab_range.max():.1f}]")
    print("[OK] Phase 3b complete.")

    # Expected plays for the off-ball play types, putbacks and transition (volume_baseline.py).
    # Transition plays = scoring + playmaking plays, the same total Phase 4 applies its baseline to.
    print("[INFO] Computing expected plays (position)...")
    positions = vb.load_positions(pos_path)
    tr_pm = pt3b.set_index("PLAYER_ID")["est_tr_pm_plays_final"]
    tr_plays = pt2.set_index("PLAYER_ID")["scoring_plays"]
    tr_plays = tr_plays + tr_pm.reindex(tr_plays.index).fillna(0.0)
    vol_plays = {k: pt1a[k].set_index("PLAYER_ID")["scoring_plays"] for k in vb.OFFBALL_KEYS}
    vol_plays["transition"] = tr_plays
    vol = vb.expected_plays(df, vol_plays, positions, cfg)
    vp = vol.drop_duplicates("PLAYER_ID")
    no_pos = int((vp["position_index"].isna() & (df.set_index("PLAYER_ID")["pbp__OffPoss"]
                  .reindex(vp["PLAYER_ID"]).to_numpy() >= cfg["POSITION_MIN_POSS"])).sum())
    if no_pos:
        print(f"[WARN] {no_pos} players with Poss >= {cfg['POSITION_MIN_POSS']} have no position index; "
              f"they get league-average expected volume")
    print(f"[OK]   {vp.shape[0]} players")
    expected = {k: vol[vol["key"] == k].set_index("PLAYER_ID")["expected"] for k in vb.VOLUME_KEYS}
    cn_plays = pt3b.set_index("PLAYER_ID")["est_cn_pm_plays"]
    cn_plays.index = cn_plays.index.astype("int64")
    expected["connective"] = vb.expected_one(df, cn_plays, positions, cfg, "connective")
    if title:
        expected = tb.expected(expected)
    pt3b = connective_pab(pt3b, ob, cfg, cfg["VOLUME_SHARE"]["connective"], expected["connective"])
    if title:
        pt3b = tb.connective(pt3b, cfg["VOLUME_SHARE"]["connective"])
    print(f"[OK]   Connective passing PAB range [{pt3b['cn_playmaking_pab'].min():.1f}, "
          f"{pt3b['cn_playmaking_pab'].max():.1f}]")

    # Phase 1b — needs the on-ball averages from Phase 3b.
    # Off-ball play types and putbacks: per-player baseline from expected plays. On-ball play types:
    # the on-ball average.
    print("[INFO] Running Phase 1b...")
    # From XFG_FIRST_SEASON on: each shooter's baseline adds the shot quality his passers set up for
    # him, spread across his play types (passer_shooter_split.py)
    sq_adj = pd.DataFrame()
    if sq_split is not None:
        w8 = pss.playtype_weights(_pct_ast_data["intermediate"]["transition_cs_fraction"])
        stg1 = df.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
        stg1 = stg1.set_index(stg1["PLAYER_ID"].astype("int64"))
        fgm = pd.DataFrame({s: stg1[f"nba_pt_{s}__FGM"] for s in w8})
        ids = {s: (pt1a[s]["PLAYER_ID"] if s != "transition" else pt2["PLAYER_ID"]).astype("int64")
               for s in w8}
        has_row = pd.DataFrame({s: pd.Series(True, index=pd.Index(ids[s].unique())) for s in w8}).fillna(False)
        sq_adj, sq_lost = pss.spread(sq_split["from_passers"], fgm, has_row, w8)
        print(f"[OK]   Shot quality from passers spread across play types: "
              f"{sq_adj.abs().sum().sum():.0f} pts moved, {sq_lost:.1f} pts dropped (players with no "
              f"play-type row)")

    def _adj(slug: str) -> pd.Series | None:
        return sq_adj[slug] if slug in sq_adj.columns else None

    pt1b: dict[str, pd.DataFrame] = {}
    for pt in PLAYTYPES:
        slug = pt["slug"]
        rows = pt1a[slug]
        if slug in vb.OFFBALL_KEYS:
            pt1b[slug] = phase1b_playtype(rows, ob, cfg, share=cfg["VOLUME_SHARE"][slug],
                                          expected=expected[slug], sq_adj=_adj(slug))
            if title:
                pt1b[slug] = tb.playtype(pt1b[slug], slug, cfg["VOLUME_SHARE"][slug])
        else:
            pt1b[slug] = phase1b_playtype(rows, ob, cfg, sq_adj=_adj(slug))
        print(f"[OK]   {pt['name']:14s} ({slug}): PAB range "
              f"[{pt1b[slug]['pab'].min():.1f}, {pt1b[slug]['pab'].max():.1f}]")
    print("[OK] Phase 1b complete.")

    # Phase 4 — Transition Playmaking (depends on Phase 2 + Phase 3b)
    print("[INFO] Running Phase 4 (Transition Playmaking)...")
    pt4 = phase4_transition(pt2, pt3b, ob, cfg,
                            share=cfg["VOLUME_SHARE"]["transition"], expected=expected["transition"],
                            sq_adj=_adj("transition"))
    if title:
        pt4 = tb.transition(pt4, cfg["VOLUME_SHARE"]["transition"])
    pc_range = pt4["points_created"]
    checksum = (pt4["scoring_points_created"] + pt4["playmaking_points_created"] - pt4["points_created"]).abs().max()
    print(f"[OK]   Phase 4: {len(pt4)} players  "
          f"rPC range [{pc_range.min():.1f}, {pc_range.max():.1f}]  "
          f"checksum max={checksum:.4f}")
    print("[OK] Phase 4 complete.")

    # Phase 6 — Assemble final output
    print("[INFO] Running Phase 6 (Assemble)...")
    season_type_label = "RS" if season_type == "Regular Season" else "Playoffs"
    chart_out: dict = {}
    out_df = phase6_assemble(pt1b, pt3b, pt4, df, season, cfg, season_type_label, chart_out=chart_out)
    print(f"[OK]   Phase 6: {len(out_df)} players × {len(out_df.columns)} columns")

    # Write output CSV
    if args.output:
        out_path = args.output
    else:
        season_year = season.split("-")[1]  # "2024-25" → "25"
        out_filename = f"league-table-20{season_year}{'-playoffs' if playoffs else ''}.csv"
        out_path = os.path.join(REPO_ROOT, "assets", "data", "season-title" if title else "season", out_filename)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    # Multiply percentage columns by 100 for website display (e.g. 0.643 → 64.3)
    pct_cols = [
        "% Playmaking",
        "On-ball share",
        "On-ball playmaking ratio",
        "Transition playmaking ratio",
        "Estimated play-type share",
    ] + [c for c in out_df.columns if c.endswith((" creation usage", " shot share", " eFG%", " TS%", " rTS", " rPE", " rTOV"))]
    for col in pct_cols:
        if col in out_df.columns:
            out_df[col] = out_df[col] * 100

    # Drop ghost rows that have no player name (outer-merge artifacts with all-null data)
    before = len(out_df)
    keep = out_df["Player"].notna() & (out_df["Player"].astype(str).str.strip() != "")
    out_df = out_df[keep].copy()
    dropped = before - len(out_df)
    if dropped:
        print(f"[INFO] Dropped {dropped} blank-Player row(s) from output")
    if title:   # Ceiling factor, against the league baseline's file for the season
        league_path = args.league_input or os.path.join(REPO_ROOT, "assets", "data", "season",
                                                        f"league-table-20{season.split('-')[1]}.csv")
        if not os.path.exists(league_path):
            raise FileNotFoundError(f"Missing league-baseline file: {league_path}. Run build_season.py without "
                                    f"--baseline title first.")
        # The same players in the same order (both from the season's staging file): matched row by row, as
        # two players can share a name
        lg = pd.read_csv(league_path, usecols=["Player", "Tm", "Total rPC/75"])
        if len(lg) != len(out_df) or not (lg[["Player", "Tm"]].to_numpy() == out_df[["Player", "Tm"]].to_numpy()).all():
            raise ValueError(f"The players in {league_path} don't match this run's: rebuild it first")
        lg_75 = pd.Series(lg["Total rPC/75"].to_numpy(), index=out_df.index)
        out_df["Ceiling factor"] = tb.ceiling_factor(out_df["Total rPC/75"], lg_75, out_df["Possessions"])
        cf = out_df["Ceiling factor"].dropna()
        print(f"[OK]   Ceiling factor: {len(cf)} players with {tb.CEILING_FACTOR_LINE['MIN_POSS']:,}+ possessions, "
              f"{cf.min():.0f} to {cf.max():.0f}" if len(cf) else "[OK]   Ceiling factor: no players with enough possessions yet")
    out_df.to_csv(out_path, index=False)
    print(f"[OK]   Written: {out_path}")
    if title:   # the shot chart doesn't depend on the baseline
        print("[OK] Phase 6 complete.")
        return 0

    # Shot chart file: same rows and keys as the season CSV, percentages 0-100 (full precision; the
    # website's rounded copy is made by scripts/site/build_site_csv.py)
    chart_df = chart_out["df"][keep].copy()
    for col in chart_df.columns[4:]:
        if col.endswith("%"):
            chart_df[col] = chart_df[col] * 100
    chart_path = args.shot_chart_output or os.path.join(
        REPO_ROOT, "assets", "data", "shot-chart",
        f"shot-chart-20{season.split('-')[1]}{'-playoffs' if season_type_slug == 'playoffs' else ''}.csv")
    os.makedirs(os.path.dirname(chart_path), exist_ok=True)
    chart_df.to_csv(chart_path, index=False)
    print(f"[OK]   Written: {chart_path} ({len(chart_df.columns)} columns)")
    print("[OK] Phase 6 complete.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
