import json

import pandas as pd

# ── Fixed constants (season-independent) ─────────────────────────────────────

# Passing & playmaking
# Free throws in passing (docs/calculation_spec.md). An NBA.com free-throw assist is a pass to a teammate
# fouled on a missed shot within one dribble; and-ones count as ordinary assists. NBA.com's assist points
# include the free throws of free-throw assists, and the made and-one free throw up to
# AND1_IN_AST_PTS_LAST_SEASON. Its potential assists include the fouled passes up to the season before
# FT_AST_PLAYS_FIRST_SEASON; from then on they're added as passing plays. Free throws are valued at the
# season's league points per trip (nba_pbp_ft_values.json); these are used if that file is missing.
FT_AST_PLAYS_FIRST_SEASON   = "2024-25"
AND1_IN_AST_PTS_LAST_SEASON = "2024-25"
PTS_PER_FT_TRIP_DEFAULT     = 1.58     # points per shooting-foul trip after a missed shot, 2013-14 to 2025-26: 1.52-1.61
PTS_PER_AND1_FT_DEFAULT     = 0.74     # points per and-one free throw, 2013-14 to 2025-26: 0.71-0.76
# Padded PPPA: this many plays at the league average. Chosen by the padding rule (predict each passer's
# next season, 2013-14 to 2024-25; among paddings within one standard error of the best, resampling
# players, the lightest, which keeps the most variation): docs/playmaking_methodology.md.
PADDING_VOLUME      = 800
# Before TRACKING_FIRST_SEASON his passing plays and points are estimated (scripts/stage/early_passing.py),
# so his rate is noisier: EARLY_PADDING_VOLUME plays at the league average, chosen by the same rule on the
# estimate run on 2013-14 to 2023-24. Each passer's gap from the league average can then be stretched by
# EARLY_STRETCH, fitted so the play-weighted spread of padded points per passing play matches full data's in
# 2013-14 to 2022-23 (docs/playmaking_methodology.md). At paddings 800 and 700, with the early level set from
# assists, the fit is 0.98: early-style passers already vary as much as full data, so no stretch.
EARLY_PADDING_VOLUME = 700
EARLY_STRETCH        = 1.0
# NBA.com's potential assists count the same basketball differently in three camera eras. Each era is
# scaled so its potential assists per shot after a catch play (Synergy) match 2017-18 to 2023-24:
# (last season of the era, factor) for the eras before, (first season, factor) for the era after.
POTENTIAL_AST_EARLY = ("2016-17", 0.92)   # SportVU, 2013-14 to 2016-17
POTENTIAL_AST_LATE  = ("2024-25", 0.94)   # from 2024-25 on
# NBA.com recorded about half the usual free-throw assists in these seasons. His free-throw assist credit
# uses his count times this, so the league's free-throw assists per foul trip after a missed shot match
# 2016-17 and 2019-20; taking free throws out of NBA.com's assist points still uses NBA.com's count.
FT_AST_CREDIT_SCALE = {"2017-18": 2.00, "2018-19": 2.07}
HC_CLAMP_MAX        = 0.86859  # Upper bound for half-court scoring %
HC_CLAMP_MIN        = 0.7234   # Lower bound for half-court scoring %

# Shot-quality padding (seasons with NBA.com per-shot xFG; scripts/analysis/xfg_prior_test.py).
# From XFG_FIRST_SEASON on, padded PPPA uses XFG_PADDING_VOLUME plays at the passer's own
# shot-quality estimate instead of PADDING_VOLUME plays at the league average.
XFG_FIRST_SEASON    = "2025-26"
XFG_PADDING_VOLUME  = 600      # least padding within 0.3% of the best year-over-year RMSE
# xFG floor by kind of shot: an assisted make's xFG below the floor for its kind counts as the floor, so
# a rare make on a very hard shot can't stand for many attempts. The floor is the XFG_FLOOR_PCTL point of
# that kind's xFG over the season's shots without a dribble word (scripts/analysis/xfg_floor_by_kind.py).
# Kinds: threes, and twos by distance with XFG_FLOOR_EDGES_FT as the boundaries.
XFG_FLOOR_PCTL      = 0.05
XFG_FLOOR_EDGES_FT  = (3, 10, 16)
XFG_PRIOR_MAKES     = 50       # extra assisted makes at the league's shot quality

# Shots after a dribble move: play-by-play descriptions with one of these words, matched with spaces
# and hyphens removed ("Step Back", "step-back" and "stepback" all count). Used by the shot-quality
# estimate, the passer/shooter split and each passer's share of assisted points within one dribble.
DRIBBLE_WORDS       = ("pullup", "stepback", "driving", "fadeaway", "turnaround", "floating")

# Each passer's share of assisted points within one dribble (scripts/analysis/passer_dribble_share.py,
# docs/passer_dribble_share_results.md): his share of assisted points on shots without a dribble word,
# corrected for the arenas' scorekeepers (scripts/stage/passer_dribble.py), over the league's, padded
# toward his predicted share (scripts/calculate/passer_share_model.py) with this many assisted points.
# Before PASSER_DRIBBLE_FIRST_SEASON, passers' own shares can't be told apart from the arenas, so every
# passer gets his predicted share.
PASSER_DRIBBLE_PADDING      = 500
PASSER_DRIBBLE_FIRST_SEASON = "2015-16"

# Splitting the quality of shots set up by a pass between passer and shooter (same seasons;
# scripts/calculate/passer_shooter_split.py, tested in scripts/analysis/shot_quality_split.py)
SQ_CLOSE_FT         = 10       # shots inside this distance are one kind; farther jump shots are catch-and-shoot
SQ_PUTBACK_WORDS    = ("tip", "putback")

# HC playmaking regression coefficients
HC_REG_INTERCEPT  = -165.3686815
HC_REG_PLAYMAKING =    0.815899448
HC_REG_OBS        =    0.025486432
HC_REG_HCPCT      =  208.2506342

# Transition playmaking regression coefficients
TR_REG_INTERCEPT  =  171.1093094
TR_REG_TRANSITION =    0.015129861
TR_REG_PLAYMAKING =    0.166406246
TR_REG_HCPCT      = -215.8731256

# On-ball volume part (docs/2026-12-03_baseline_refinement_plan.md, step 9; scripts/calculate/onball_volume.py).
# Value of a team's k-th on-ball play per 75 vs the on-ball average, from least to most efficient option,
# as a cubic in q = k / team load (team load = 5 x equal share). Highest power first (numpy.poly1d order).
# Fitted on 2013-14 to 2025-26 player-seasons with 50+ on-ball plays, luck removed (up to three seasons of each
# player's results, older seasons counting less), each counted by its possessions
# (scripts/analysis/onball_volume_analysis.py).
# On-ball plays are on-ball scoring plus on-ball passing only (connective passing is off-ball).
OB_VOLUME_CURVE = (0.5594, -0.7996, 0.5781, -0.1986)
# Share of his extra or missing on-ball plays due to him: slope of next season's excess on this season's,
# players who change teams vs players who stay (same script).
OB_VOLUME_SHARE = 0.91

# Title baseline (scripts/calculate/title_baseline.py): every baseline as it is for a title winner's players,
# not the league's. Each team 1984-85 to 2025-26 counts by its chance of the title that season (each point of
# net rating multiplies a team's chances by 1.75, against the other teams that season); each baseline is
# refitted the same way as the league's at net ratings -8 to +13 (2013-14 to 2025-26 players, by their
# latest team, teams near each net rating counting more: Gaussian weights, width 1.5) and averaged over
# those title chances. Fitted in the Insights article on teammates; fixed here like the league's baselines.
#   OB_SHIFT      added to the on-ball average (points per play)
#   OB_SHARE      equal share, as a multiple of the league's
#   OB_CURVE      on-ball volume curve (as OB_VOLUME_CURVE)
#   D             added to each play type's league average (points per play, turnovers included)
#   R             each play type's expected plays, as a multiple of the league's
#   NET_WEIGHTS   (net rating, weight): the title winners' share at each net rating, for netting the
#                 on-ball volume part to zero over a title winner's players (Gaussian weights, width 1.5)
TITLE_BASELINE = {
    "OB_SHIFT": 0.050354,
    "OB_SHARE": 0.975600,
    "OB_CURVE": (0.412747, -0.652242, 0.600676, -0.242443),
    "D": {"spotup": 0.043200, "offscreen": 0.045265, "handoff": 0.023945, "prrollman": 0.017278,
          "cut": 0.038866, "offrebound": 0.008553, "connective": 0.045476, "transition": 0.038478},
    "R": {"spotup": 0.996639, "offscreen": 1.157645, "handoff": 0.896434, "prrollman": 0.982099,
          "cut": 1.030586, "offrebound": 0.911800, "connective": 1.044518, "transition": 1.035714},
    "NET_WIDTH": 1.5,
    "NET_WEIGHTS": (
        (-8.0, 0.00005), (-7.5, 0.00001), (-7.0, 0.00003), (-6.5, 0.00003), (-6.0, 0.00006), (-5.5, 0.00010),
        (-5.0, 0.00014), (-4.5, 0.00017), (-4.0, 0.00031), (-3.5, 0.00039), (-3.0, 0.00047), (-2.5, 0.00052),
        (-2.0, 0.00118), (-1.5, 0.00191), (-1.0, 0.00140), (-0.5, 0.00343), (0.0, 0.00264), (0.5, 0.00289),
        (1.0, 0.00578), (1.5, 0.00657), (2.0, 0.00875), (2.5, 0.01304), (3.0, 0.01192), (3.5, 0.01506),
        (4.0, 0.01958), (4.5, 0.01730), (5.0, 0.02769), (5.5, 0.03156), (6.0, 0.02372), (6.5, 0.04306),
        (7.0, 0.05719), (7.5, 0.06386), (8.0, 0.07076), (8.5, 0.08483), (9.0, 0.09376), (9.5, 0.07895),
        (10.0, 0.08617), (10.5, 0.04498), (11.0, 0.02541), (11.5, 0.00847), (12.0, 0.01685), (12.5, 0.03900),
        (13.0, 0.09002)),
}
# Ceiling factor: how much of a player's value holds up next to a title winner's players, against players
# who were as valuable against the league's baseline. Straight line through every regular season 2005-06 to
# 2025-26 with 1,000+ possessions: title-baseline Total rPC/g = SLOPE x league-baseline Total rPC/g +
# INTERCEPT; SD = the standard deviation of the seasons' gaps from it. 100 is on the line, every 10 points
# one standard deviation. Blank under MIN_POSS possessions: the line is for players with a full season's
# minutes (a player's gap grows with his minutes, so the line doesn't fit players with few).
CEILING_FACTOR_LINE = {"SLOPE": 0.848460, "INTERCEPT": -0.652204, "SD": 0.232301, "MIN_POSS": 1000}

# Volume credit for off-ball play types, putbacks and transition
# (docs/2026-12-03_baseline_refinement_plan.md, steps 3 and 5).
# PC = n·(p − b), b = avg − s·(avg − HC)·(n − E)/n, E = expected plays for his position.
#
# Player's share s of his volume: how much of a play type's volume follows him when he
# changes teams (scripts/analysis/credit_curve_fit.py, method 2, one share at every volume).
VOLUME_SHARE = {
    "spotup":     0.79,
    "offscreen":  0.65,
    "handoff":    0.57,
    "prrollman":  0.53,
    "cut":        0.75,
    "offrebound": 0.90,
    "transition": 0.80,
    # connective passing: scripts/analysis/fit_connective_volume.py (covariance ratio, movers vs stayers;
    # 0.75, uncertainty 0.17)
    "connective": 0.75,
}
# Expected volume by position: cubic in the Basketball-Reference position index (1 = PG, 5 = C),
# giving volume as a multiple of the league rate. Highest power first (numpy.poly1d order).
# Fitted on 2013-14 to 2025-26, Poss >= 600, weighted by possessions
# (scripts/analysis/expected_volume_by_position.py). Transition counts scoring + playmaking plays.
EXP_VOLUME_COEFS = {
    "spotup":     (-0.048879,  0.285619, -0.308358,  0.970287),
    "offscreen":  ( 0.122627, -1.361516,  4.262914, -2.365345),
    "handoff":    ( 0.096559, -1.008324,  2.728560, -0.452151),
    "prrollman":  ( 0.055934, -0.139031, -0.042363,  0.220409),
    "cut":        ( 0.067676, -0.447100,  1.124679, -0.458188),
    "offrebound": ( 0.073378, -0.438675,  0.997558, -0.415029),
    "transition": (-0.035677,  0.299962, -0.937901,  2.131304),
    # connective passing plays (scripts/analysis/fit_connective_volume.py)
    "connective": (-0.020299,  0.263379, -0.938392,  1.845523),
}
# Connective passing quality relative to on-ball passing: league points per possession on catch plays not
# set up by an on-ball pass over points per possession after an on-ball pass (Synergy). Measured each
# season Synergy covers (passing_split.connective_ratio); this, their average, in the seasons after.
CN_PPP_RATIO_DEFAULT = 0.968
EXP_RATIO_FLOOR      = 0.05   # lowest expected volume, as a multiple of the league rate
POSITION_MIN_POSS    = 600    # players with fewer possessions and no position index aren't warned about

# Filling play types NBA.com doesn't list (scripts/stage/fill_playtypes.py,
# docs/filling_every_cell_plan.md 1a). Expected plays = his rate per possession, padded toward the
# rate for his position: (his plays + K x position rate) / (his possessions + K), K = possessions below.
# Position curves: EXP_VOLUME_COEFS for the off-ball play types, putbacks and transition; the on-ball
# play types are fitted the same way on NBA.com plays (scripts/analysis/fill_expected_rates.py).
# Fitted on 2013-14 to 2025-26 (scripts/analysis/fill_expected_rates.py, docs/fill_padding_results.md):
# on-ball curves on players with 600+ possessions. Padding chosen the way PADDING_VOLUME was: predict each
# player's rate from earlier seasons, RMSE across players with 600+ possessions in both seasons, the least
# K within 0.3% of the best. Earlier seasons used: 1, or 3 (weights 1, 0.7, 0.5) where three beat one by
# more than 0.3%.
FILL_ONBALL_COEFS = {
    "iso":           (-0.075517, 0.704014, -2.208745, 3.309012),
    "prballhandler": (-0.039710, 0.486159, -2.335188, 4.484023),
    "postup":        (-0.024451, 0.442970, -1.275974, 1.119251),
    "misc":          ( 0.015772, 0.003763, -0.414623, 1.538184),
}
FILL_PADDING_POSS = {
    "iso":           200,
    "prballhandler": 400,
    "prrollman":     1500,
    "postup":        500,
    "spotup":        1500,
    "handoff":       1000,
    "cut":           1250,
    "offscreen":     600,
    "offrebound":    1000,
    "misc":          2000,
    "transition":    1000,
}
FILL_HISTORY_SEASONS = {
    "iso": 1, "prballhandler": 1, "prrollman": 1, "postup": 1, "spotup": 3, "handoff": 1,
    "cut": 3, "offscreen": 1, "offrebound": 3, "misc": 3, "transition": 3,
}
FILL_HISTORY_WEIGHTS = (1.0, 0.7, 0.5)   # most recent season first
# Free throws in no play type: they come off a player's box score before the fill, and count in his
# On-ball points but not in points created (docs/filling_every_cell_plan.md, 1d).
FILL_FT_OUTSIDE = ["technical"]
# Seasons whose play-type rows NBA.com leaves out come from the old Synergy downloads
# (scripts/ingest/synergy_archive.py) instead of the estimate (docs/filling_every_cell_plan.md, 1g).
#   "full":    the archive has the whole season; every row NBA.com doesn't list takes Synergy's numbers.
#   "to_date": the archive stops part-way (2023-24: games through March 20, 2024). Synergy's counts are
#              each row's minimum, and the estimate adds only the rest of the season.
# First season with NBA.com's camera tracking (potential assists, play types, shot kinds). Earlier
# seasons take play types from the Synergy archive and estimate passing (docs/playmaking_methodology.md)
TRACKING_FIRST_SEASON = "2013-14"
# Synergy's files of shots after passes out of isolation, pick-and-roll and post-ups count far fewer such
# passes before this season (a recording change: on-ball shots per assist 0.35-0.43, then 0.67-0.85).
# Earlier seasons treat them as a minimum: the chance count works from assists, the three-way split predicts
# the half-court part, and the one-dribble share model drops its on-ball input.
SYNERGY_ONBALL_FIRST_SEASON = "2009-10"
# His on-ball share of his half-court bad passes is padded toward his expected share by this many of his
# play-type bad passes (passing_split._with_bad_passes): the lightest padding within one standard error of
# the best at predicting next season's split, 2005-06 to 2025-26 (best 35).
BAD_PASS_SPLIT_PADDING = 25

FILL_SYNERGY = {
    **{f"{y}-{str(y + 1)[2:]}": "full" for y in range(2005, 2023)},
    "2023-24": "to_date",
}
# The playoffs: the archive has every playoffs from 2005-06 to 2021-22, so they take Synergy's rows the same
# way (NBA.com's play types start in 2013-14; earlier playoffs have only Synergy's).
FILL_SYNERGY_PLAYOFFS = {f"{y}-{str(y + 1)[2:]}": "full" for y in range(2005, 2022)}

# Synergy's archive filed more turnovers as Misc (and fewer on catch plays) than today's scorekeeping. Seasons
# whose every play-type row is Synergy's (to REFILE_LAST_SEASON) have each player's catch plays brought up to
# today's rates (REFILE_REFERENCE, NBA.com's play types) x the season's real turnover level, from his own
# turnovers where Synergy over-filed them (scripts/stage/refile_turnovers.py; docs/playmaking_methodology.md).
REFILE_LAST_SEASON = "2012-13"
REFILE_REFERENCE = ("2013-14", "2022-23")
# Where the extra turnovers sit, if not Misc: the 2005-06 regular season's isolations (17.9% turnovers, against
# 8.5-11.7% in every other season) and transition (14.5%, against 11.3-12.9%); its Misc rate is today's.
REFILE_DONORS = {("2005-06", "regular"): ["Isolation", "Transition"]}


def has_dribble_move(text: pd.Series) -> pd.Series:
    """True where a play-by-play shot description has a dribble word (DRIBBLE_WORDS)."""
    t = text.fillna("").str.lower().str.replace(r"[\s\-]", "", regex=True)
    return t.str.contains("|".join(DRIBBLE_WORDS), regex=True)


def fill_config() -> dict:
    """Settings for scripts/stage/fill_playtypes.py."""
    return {
        "FILL_POSITION_COEFS": {**EXP_VOLUME_COEFS, **FILL_ONBALL_COEFS},
        "FILL_RATIO_FLOOR":    EXP_RATIO_FLOOR,
        "FILL_PADDING_POSS":   FILL_PADDING_POSS,
        "FILL_HISTORY_SEASONS": FILL_HISTORY_SEASONS,
        "FILL_HISTORY_WEIGHTS": FILL_HISTORY_WEIGHTS,
        "FILL_FT_OUTSIDE":     FILL_FT_OUTSIDE,
        "FILL_SYNERGY":        FILL_SYNERGY,
        "FILL_SYNERGY_PLAYOFFS": FILL_SYNERGY_PLAYOFFS,
    }

# Share of each half-court play type's NBA.com turnovers that are not bad passes. NBA.com files a play by
# how the possession started for him, so a bad pass after catching a handoff is a handoff turnover.
# Used to spread a player's half-court non-pass turnovers over his play types (build_season.py).
# Fitted on 2013-14 to 2025-26 player-seasons with 40+ turnovers, shares kept between 0 and 1
# (scripts/analysis/fit_tov_nonpass_share.py; docs/tov_nonpass_share_results.md).
NONPASS_TOV_SHARE = {
    "iso":           0.94,
    "prballhandler": 0.25,
    "postup":        0.76,
    "misc":          0.41,
    "prrollman":     0.88,
    "handoff":       0.64,
    "spotup":        0.71,
    "offscreen":     0.58,
    "cut":           1.00,
    "offrebound":    1.00,
}


def load_league_averages(path: str) -> dict:
    """
    Load the season type's league averages from the raw JSON file nba_pbp_league_averages.py writes
    (counted from the play-by-play, in points per play and shares).

    Returns a dict with keys:
        LG_HC_PPP       half-court points per play (the worth of a transition pass, TR_PPP_RATIO)
        LG_HC_OREB_PCT  half-court offensive rebound rate
        LG_PUTBACK_PPP  putback points per play
        TOV_PENALTY     the turnover charge, -LG_HC_OREB_PCT x LG_PUTBACK_PPP: the expected value of the
                        offensive rebound chance a miss gets and a turnover doesn't
    """
    with open(path, encoding="utf-8") as f:
        v = json.load(f)["values"]
    return {
        "LG_HC_PPP":      v["hc_pts_per_play"],
        "LG_HC_OREB_PCT": v["hc_oreb_pct"],
        "LG_PUTBACK_PPP": v["putback_pts_per_play"],
        "TOV_PENALTY":    -v["hc_oreb_pct"] * v["putback_pts_per_play"],
    }


def build_config(league_averages_path: str) -> dict:
    """
    Return the full config dict passed through the entire calculation pipeline:
    all fixed constants merged with the season type's league averages (pbp_league_averages.json).
    """
    return {
        # Fixed
        "FT_AST_PLAYS_FIRST_SEASON":   FT_AST_PLAYS_FIRST_SEASON,
        "AND1_IN_AST_PTS_LAST_SEASON": AND1_IN_AST_PTS_LAST_SEASON,
        "PTS_PER_FT_TRIP":             PTS_PER_FT_TRIP_DEFAULT,
        "PTS_PER_AND1_FT":             PTS_PER_AND1_FT_DEFAULT,
        "PADDING_VOLUME":      PADDING_VOLUME,
        "TRACKING_FIRST_SEASON": TRACKING_FIRST_SEASON,
        "EARLY_PADDING_VOLUME": EARLY_PADDING_VOLUME,
        "EARLY_STRETCH":       EARLY_STRETCH,
        "POTENTIAL_AST_EARLY": POTENTIAL_AST_EARLY,
        "POTENTIAL_AST_LATE":  POTENTIAL_AST_LATE,
        "FT_AST_CREDIT_SCALE": FT_AST_CREDIT_SCALE,
        "CN_PPP_RATIO_DEFAULT": CN_PPP_RATIO_DEFAULT,
        "XFG_FIRST_SEASON":    XFG_FIRST_SEASON,
        "XFG_PADDING_VOLUME":  XFG_PADDING_VOLUME,
        "XFG_FLOOR_PCTL":      XFG_FLOOR_PCTL,
        "XFG_FLOOR_EDGES_FT":  XFG_FLOOR_EDGES_FT,
        "XFG_PRIOR_MAKES":     XFG_PRIOR_MAKES,
        "DRIBBLE_WORDS":       DRIBBLE_WORDS,
        "PASSER_DRIBBLE_PADDING": PASSER_DRIBBLE_PADDING,
        "PASSER_DRIBBLE_FIRST_SEASON": PASSER_DRIBBLE_FIRST_SEASON,
        "SQ_CLOSE_FT":         SQ_CLOSE_FT,
        "SQ_PUTBACK_WORDS":    SQ_PUTBACK_WORDS,
        "HC_CLAMP_MAX":        HC_CLAMP_MAX,
        "HC_CLAMP_MIN":        HC_CLAMP_MIN,
        "HC_REG_INTERCEPT":    HC_REG_INTERCEPT,
        "HC_REG_PLAYMAKING":   HC_REG_PLAYMAKING,
        "HC_REG_OBS":          HC_REG_OBS,
        "HC_REG_HCPCT":        HC_REG_HCPCT,
        "TR_REG_INTERCEPT":    TR_REG_INTERCEPT,
        "TR_REG_TRANSITION":   TR_REG_TRANSITION,
        "TR_REG_PLAYMAKING":   TR_REG_PLAYMAKING,
        "TR_REG_HCPCT":        TR_REG_HCPCT,
        "OB_VOLUME_CURVE":     OB_VOLUME_CURVE,
        "OB_VOLUME_SHARE":     OB_VOLUME_SHARE,
        "VOLUME_SHARE":         VOLUME_SHARE,
        "EXP_VOLUME_COEFS":     EXP_VOLUME_COEFS,
        "EXP_RATIO_FLOOR":      EXP_RATIO_FLOOR,
        "POSITION_MIN_POSS":    POSITION_MIN_POSS,
        "FILL_FT_OUTSIDE":      FILL_FT_OUTSIDE,
        # Season-specific (from the play-by-play)
        **load_league_averages(league_averages_path),
    }


def potential_ast_factor(season: str, cfg: dict | None = None) -> float:
    """Scale for NBA.com's potential assists in this season's camera era (POTENTIAL_AST_EARLY/LATE)."""
    early = (cfg or {}).get("POTENTIAL_AST_EARLY", POTENTIAL_AST_EARLY)
    late = (cfg or {}).get("POTENTIAL_AST_LATE", POTENTIAL_AST_LATE)
    if season <= early[0]:
        return early[1]
    if season >= late[0]:
        return late[1]
    return 1.0
