"""
scripts/calculate/title_baseline.py

The title baseline, used by build_season.py --baseline title (regular season only): every baseline as it is
for a title winner's players, not the league's (config.TITLE_BASELINE), and the Ceiling factor.

What changes from the league's calculation, and only that:
  - the on-ball average rises by OB_SHIFT; the on-ball volume part uses OB_CURVE, an equal share OB_SHARE
    times the league's, and nets to zero over the league's players each counted by his possessions times
    his team's likeness to a title winner (player_weights);
  - each off-ball play type, connective passing and transition: the league average rises by D[key] on the
    plays his baseline puts at the average (his plays less the volume share's part of the gap from his
    expected plays), and his expected plays are R[key] times the league's. The volume credit takes the
    rest of D[key], so the split between the two stays as in the league's calculation.
His own plays and efficiency, the shares of volume and the padding stay as they are.

Ceiling factor = 100 + 10 x (title-baseline Total rPC/75 - typical title-baseline Total rPC/75 for his
league-baseline Total rPC/75) / SD (config.CEILING_FACTOR_LINE), for players with 250+ possessions.
"""

import os

import numpy as np
import pandas as pd

from scripts.calculate.config import CEILING_FACTOR_LINE, TITLE_BASELINE

T = TITLE_BASELINE
NET_FILE = "nba_team_net_rating.parquet"


def team_net_ratings(raw_dir: str) -> pd.Series:
    """Each team's regular-season net rating, by its abbreviation that season."""
    path = os.path.join(raw_dir, NET_FILE)
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing REQUIRED raw file: {path}. Run scripts/ingest/nba_team_net_rating.py first.")
    net = pd.read_parquet(path).set_index("TEAM_ID")["NET_RATING"]
    g = pd.read_parquet(os.path.join(raw_dir, "nba_player_team_games.parquet"), columns=["TEAM_ID", "TEAM_ABBREVIATION"])
    abbr = g.drop_duplicates("TEAM_ABBREVIATION").set_index("TEAM_ABBREVIATION")["TEAM_ID"]
    out = abbr.map(net)
    if out.isna().any():
        raise ValueError(f"Teams with no net rating: {sorted(out.index[out.isna()])}")
    return out


def player_weights(team: pd.Series, poss: pd.Series, net: pd.Series) -> pd.Series:
    """
    Each player's weight for netting the on-ball volume part to zero, by PLAYER_ID.

    team: each player's latest team (abbreviation); poss: his possessions; net: team_net_ratings.
    At each net rating x in NET_WEIGHTS, a player counts by the Gaussian likeness of his team's net rating
    to x, scaled so the season's possessions at x add up to x's share of title winners. His weight is the
    sum over x. Players whose team has no net rating count 0.
    """
    x = np.array([a for a, _ in T["NET_WEIGHTS"]])
    share = np.array([b for _, b in T["NET_WEIGHTS"]])
    n = team.map(net).to_numpy(float)
    p = poss.reindex(team.index).fillna(0.0).to_numpy(float)
    k = np.exp(-0.5 * ((n[:, None] - x[None, :]) / T["NET_WIDTH"]) ** 2)
    k[np.isnan(n)] = 0.0
    z = (k * p[:, None]).sum(0)
    return pd.Series((k / np.where(z > 0, z, np.inf) * share).sum(1), index=team.index)


def onball(ob: dict) -> dict:
    """On-ball averages with the title baseline's on-ball average."""
    return {**ob, "OB_AVG_PPP": ob["OB_AVG_PPP"] + T["OB_SHIFT"], "OB_NET_PPP": ob["OB_NET_PPP"] + T["OB_SHIFT"]}


def onball_config(cfg: dict, weights: pd.Series) -> None:
    """The on-ball volume part's curve, equal share and netting weights (onball_volume.py)."""
    cfg["OB_VOLUME_CURVE"] = T["OB_CURVE"]
    cfg["OB_EQUAL_SHARE_SCALE"] = T["OB_SHARE"]
    cfg["OB_VOLUME_WEIGHTS"] = weights


def expected(exp: dict) -> dict:
    """Each play type's expected plays for a title winner's players."""
    return {k: v * T["R"][k] for k, v in exp.items()}


def connective(pt3b: pd.DataFrame, share: float) -> pd.DataFrame:
    """Connective passing with the title baseline's average (after connective_pab)."""
    d = T["D"]["connective"]
    n = pt3b["est_cn_pm_plays"]
    x = share * (n - pt3b["cn_expected_plays"])
    adj = (n - x) * d
    pt3b = pt3b.copy()
    pt3b["cn_baseline"] += adj
    pt3b["cn_playmaking_pab"] -= adj
    pt3b["hc_playmaking_pab"] -= adj
    pt3b["cn_volume_credit"] += x * d
    return pt3b


def playtype(r: pd.DataFrame, slug: str, share: float) -> pd.DataFrame:
    """An off-ball play type or putbacks with the title baseline's average (after phase1b_playtype)."""
    d = T["D"][slug]
    n = r["scoring_plays"]
    x = share * (n - r["expected_plays"])
    r = r.copy()
    r["pab"] -= (n - x) * d
    r["volume_credit"] += x * d
    return r


def transition(pt4: pd.DataFrame, share: float) -> pd.DataFrame:
    """Transition with the title baseline's average (after phase4_transition)."""
    d = T["D"]["transition"]
    n = pt4["total_plays"]
    x = share * (n - pt4["expected_plays"])
    adj = (n - x) * d
    sc = (pt4["scoring_plays"] / n.where(n > 0)).fillna(1.0)
    pt4 = pt4.copy()
    for c, w in (("prf_baseline", 1), ("prf_baseline_w_xtov", 1), ("scoring_prf_baseline_w_xtov", sc),
                 ("playmaking_prf_baseline_w_xtov", 1 - sc)):
        pt4[c] = pt4[c] + adj * w
    pt4["points_created"] -= adj
    pt4["scoring_points_created"] -= adj * sc
    pt4["playmaking_points_created"] -= adj * (1 - sc)
    pt4["volume_credit"] += x * d
    return pt4


def ceiling_factor(title_rpc_75, league_rpc_75, poss):
    """Ceiling factor from the two baselines' Total rPC/75; blank under MIN_POSS possessions."""
    L = CEILING_FACTOR_LINE
    typical = L["SLOPE"] * np.asarray(league_rpc_75, float) + L["INTERCEPT"]
    cf = 100 + 10 * (np.asarray(title_rpc_75, float) - typical) / L["SD"]
    return np.where(np.asarray(poss, float) >= L["MIN_POSS"], cf, np.nan)
