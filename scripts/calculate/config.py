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
PADDING_VOLUME      = 400      # Pseudo-observations for padded PPPA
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
# toward the league with this many assisted points. Before PASSER_DRIBBLE_FIRST_SEASON, passers' own
# shares don't beat the league value once arenas are taken out, so every passer gets the league value.
PASSER_DRIBBLE_PADDING      = 200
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
OB_VOLUME_CURVE = (0.5509, -0.8204, 0.4994, -0.1313)
# Share of his extra or missing on-ball plays due to him: slope of next season's excess on this season's,
# players who change teams vs players who stay (same script).
OB_VOLUME_SHARE = 0.93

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
}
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
FILL_SYNERGY = {
    **{f"{y}-{str(y + 1)[2:]}": "full" for y in range(2013, 2023)},
    "2023-24": "to_date",
}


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


def load_ctg_constants(ctg_json_path: str) -> dict:
    """
    Load season-specific CTG values from the raw JSON file produced by ctg_league_avgs.py.

    CTG stores values as "pts per 100 plays" (e.g. 97.8 → 0.978 pts/play).
    Divides by 100 so all downstream formulas operate in per-play units.

    Returns a dict with keys:
        CTG_HC_PPP, CTG_OREB_PCT, CTG_PUTBACK_PPP, CTG_TOV_PENALTY, CTG_TOV_PCT
    """
    with open(ctg_json_path, encoding="utf-8") as f:
        data = json.load(f)
    v = data["values"]

    ctg_hc_ppp      = v["hc_pts_per_play"] / 100
    ctg_oreb_pct    = v["hc_oreb_pct"]     / 100
    ctg_putback_ppp = v["pb_pts_per_play"]  / 100

    return {
        "CTG_HC_PPP":      ctg_hc_ppp,
        "CTG_OREB_PCT":    ctg_oreb_pct,
        "CTG_PUTBACK_PPP": ctg_putback_ppp,
        "CTG_TOV_PENALTY": -ctg_oreb_pct * ctg_putback_ppp,
        "CTG_TOV_PCT":     v["tov_pct"] / 100,
    }


def build_config(ctg_json_path: str) -> dict:
    """
    Return the full config dict passed through the entire calculation pipeline:
    all fixed constants merged with season-specific CTG values.
    """
    return {
        # Fixed
        "FT_AST_PLAYS_FIRST_SEASON":   FT_AST_PLAYS_FIRST_SEASON,
        "AND1_IN_AST_PTS_LAST_SEASON": AND1_IN_AST_PTS_LAST_SEASON,
        "PTS_PER_FT_TRIP":             PTS_PER_FT_TRIP_DEFAULT,
        "PTS_PER_AND1_FT":             PTS_PER_AND1_FT_DEFAULT,
        "PADDING_VOLUME":      PADDING_VOLUME,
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
        # Season-specific (CTG)
        **load_ctg_constants(ctg_json_path),
    }
