"""
scripts/stage/early_passing.py

Passing plays before NBA.com's camera tracking (seasons before TRACKING_FIRST_SEASON), estimated from
what every season has: the play-by-play (who assisted each make, and every shot), and the Synergy archive
(docs/playmaking_methodology.md, section 4).

Shots after his passes (NBA.com's potential assists without fouled passes):
  - Each assisted make stands for 1 / (his shooter's make rate on that kind of shot) chances. The make
    rate is on the shooter's shots without a dribble word and without putbacks or tips, topped up to
    SHOOTER_TOPUP shots with league-rate shots. Kinds: rim, 3-10 ft, 10-16 ft, 16 ft to the line, corner
    three, above-the-break three.
  - Synergy counted the shots after his passes out of isolation, pick-and-roll and post-ups, made and
    missed (its "including passes" files minus his own plays). His other assists (box-score assists less
    the makes among those) stand for their chances as above.
  - chances = ONBALL_FACTOR x on-ball shots + OTHER_FACTOR x chances on his other assists, both factors
    fitted to NBA.com's counts in the first camera seasons (scripts/analysis/fit_early_passing.py).
  Synergy's counts are scaled up by how much of his season Synergy saw (his box-score shots / Synergy's).
  Before SYNERGY_ONBALL_FIRST_SEASON those files count far fewer on-ball passes: chances = ASSISTS_ONLY_FACTOR
  x chances on all his assists, never below ONBALL_FACTOR x his counted on-ball shots.
  The level: the estimate tells passers apart well, but its league level drifts as shooting changes (about
  6% from 2013-17 to 2017-23, while NBA.com's real count per assist held steady). So each season's league
  total is set to its box-score assists x CHANCES_PER_ASSIST (NBA.com's era-corrected count per assist,
  2013-14 to 2022-23) and shared out in proportion to the estimate, keeping the floor above.

Fouled passes (a teammate fouled on a missed shot right after his pass; NBA.com's free-throw assists):
  - his shooters' Synergy foul rate on catch plays (cuts, rolls, spot-ups, off-screens, handoffs), topped
    up to FOUL_TOPUP possessions at the league rate, averaged over his assists weighted by their chances,
    x his chances on all his assists, x FOUL_FACTOR (fitted as above). League total: the season's
    shooting-foul trips after a missed shot (play-by-play) x FOULED_PER_TRIP, NBA.com's credited
    free-throw assists per such trip in 2013-14 to 2022-23. Shooting fouls were more common in the early
    seasons, so trips (not assists) are the anchor, as for 2017-18 and 2018-19's undercount.

passer_inputs() works for any season with the play-by-play and the Synergy archive, so the factors are
fitted on seasons with NBA.com's real counts. Factors: config/early_passing_model.json.
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import has_dribble_move, SYNERGY_ONBALL_FIRST_SEASON  # noqa: E402
from scripts.calculate.passer_share_model import zone_of        # noqa: E402
from scripts.stage.shot_distances import exact_distance         # noqa: E402

MODEL_PATH = os.path.join(REPO_ROOT, "config", "early_passing_model.json")
ONBALL = ["Isolation", "PRBallHandler", "Postup"]
CATCH = ["Spotup", "Cut", "PRRollman", "OffScreen", "Handoff"]
PLAY_TYPES = ["Isolation", "PRBallHandler", "PRRollman", "Postup", "Spotup", "Handoff", "Cut", "OffScreen",
              "OffRebound", "Misc", "Transition"]
SHOOTER_TOPUP = 200
FOUL_TOPUP = 50


def _raw(season: str, slug: str = "regular") -> str:
    return os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)


def shots(season: str, slug: str = "regular") -> pd.DataFrame:
    """Every shot in the play-by-play: shooter, passer (assisted makes), made, three, kind of shot,
    dribble word, putback."""
    R = _raw(season, slug)
    p = pd.read_parquet(os.path.join(R, "nba_pbp_shots.parquet"))
    chart_p = os.path.join(R, "nba_shot_chart.parquet")
    chart = pd.read_parquet(chart_p) if os.path.exists(chart_p) else None
    dist, _ = exact_distance(p, chart, season)
    three = p["three"].astype(bool).to_numpy()
    text = p["sub_type"].fillna("").astype(str) + " " + p["descriptor"].fillna("").astype(str)
    out = pd.DataFrame({
        "shooter": pd.to_numeric(p["shooter_id"], errors="coerce"),
        "passer": pd.to_numeric(p["assist_id"], errors="coerce"),
        "made": (pd.to_numeric(p["made"], errors="coerce") == 1).astype(int),
        "three": three,
        "zone": zone_of(dist.fillna(0.0).to_numpy(float), three),
        "word": has_dribble_move(text).to_numpy(),
        "putback": text.str.lower().str.contains("tip|putback").to_numpy(),
    })
    return out[out["shooter"].notna()].astype({"shooter": "int64"})


def shooter_rates(sh: pd.DataFrame, topup: float = SHOOTER_TOPUP) -> pd.Series:
    """Make rate by (shooter, kind of shot) on shots without a dribble word or putback, topped up to
    `topup` shots with the league's rate for that kind."""
    q = sh[~sh["word"] & ~sh["putback"]]
    g = q.groupby(["shooter", "zone"])["made"].agg(["size", "sum"])
    lg = q.groupby("zone")["made"].mean()
    allk = sh.groupby(["shooter", "zone"]).size().index
    g = g.reindex(allk).fillna(0.0)
    L = pd.Series(g.index.get_level_values("zone"), index=g.index).map(lg)
    add = (topup - g["size"]).clip(lower=0.0)
    rate = (g["sum"] + add * L) / (g["size"] + add).where(lambda x: x > 0)
    return rate.fillna(L).clip(0.01, 1.0)


def synergy(season: str, slug: str = "regular") -> pd.DataFrame:
    p = os.path.join(_raw(season, slug), "synergy_playtypes.parquet")
    sy = pd.read_parquet(p)
    sy = sy[sy["PLAYER_ID"].notna()].copy()
    sy["PLAYER_ID"] = sy["PLAYER_ID"].astype("int64")
    return sy


def coverage(sy: pd.DataFrame, box_fga: pd.Series) -> pd.Series:
    """How much of his season Synergy's files saw: his box-score shots / Synergy's in its 11 play types
    (at least 1)."""
    s = sy[sy["PLAY_TYPE"].isin(PLAY_TYPES)].groupby("PLAYER_ID")["FGA"].sum()
    return (box_fga.reindex(s.index) / s.where(s > 0)).clip(lower=1.0).fillna(1.0)


def onball_passouts(sy: pd.DataFrame) -> pd.DataFrame:
    """Synergy's plays after his passes out of isolation, pick-and-roll and post-ups (the "including
    passes" files minus his own plays): FGA, FGM, FG3M, by PLAYER_ID."""
    g = sy.groupby(["PLAYER_ID", "PLAY_TYPE"])[["FGA", "FGM", "FG3M"]].sum().unstack(fill_value=0)
    out = 0
    for t in ONBALL:
        if ("FGA", t + "WithPasses") not in g:
            continue
        d = pd.DataFrame({c: (g[(c, t + "WithPasses")] - g[(c, t)]).clip(lower=0) for c in ("FGA", "FGM", "FG3M")})
        out = d if isinstance(out, int) else out.add(d, fill_value=0)
    return out if not isinstance(out, int) else pd.DataFrame(columns=["FGA", "FGM", "FG3M"])


def catch_foul_rate(sy: pd.DataFrame, topup: float = FOUL_TOPUP) -> pd.Series:
    """Each shooter's Synergy shooting-foul rate per catch play, topped up to `topup` plays at the league's."""
    c = sy[sy["PLAY_TYPE"].isin(CATCH)].groupby("PLAYER_ID")[["POSS", "SF_POSS"]].sum()
    lg = c["SF_POSS"].sum() / c["POSS"].sum()
    add = (topup - c["POSS"]).clip(lower=0.0)
    return ((c["SF_POSS"] + add * lg) / (c["POSS"] + add).where(lambda x: x > 0)).fillna(lg)


def playoff_shooter_rates(season: str) -> pd.Series:
    """The playoffs: his regular-season make rate on each kind of shot (topped up as usual) x the playoffs'
    league rate over the regular season's for that kind. A playoffs has too few shots per shooter to
    measure his own rate (docs/playmaking_methodology.md: chosen as closest to NBA.com's real playoff
    counts, 2013-14 to 2022-23)."""
    rs, po = shots(season, "regular"), shots(season, "playoffs")
    lg = lambda sh: sh[~sh["word"] & ~sh["putback"]].groupby("zone")["made"].mean()
    ratio = (lg(po) / lg(rs)).fillna(1.0)
    rt = shooter_rates(rs)
    rt = rt * ratio.reindex(rt.index.get_level_values("zone")).to_numpy()
    # shooters with playoff shots but none in the regular season: the playoffs' own rates
    po_rt = shooter_rates(po)
    return pd.concat([rt, po_rt[~po_rt.index.isin(rt.index)]]).clip(0.01, 1.0)


def passer_inputs(season: str, box: pd.DataFrame, slug: str = "regular") -> pd.DataFrame:
    """
    Per passer (index PLAYER_ID) before the fitted factors:
      AST         box-score assists
      chance_ast  chances per assisted make (play-by-play)
      ob_fga      Synergy's shots after his on-ball passes, scaled up for games Synergy missed
      oth_c       chances on his other assists (box-score assists less the on-ball makes, twos and threes
                  at his chances per assisted two and three)
      all_c       chances on all his assists (box-score assists x chance_ast)
      foul_rate   his shooters' catch-play foul rate, weighted by chances
    box: one row per player with PLAYER_ID, AST, FGA (box score).
    The playoffs: shooters' make rates from playoff_shooter_rates() and their foul rates from the regular
    season (steadier); his on-ball counts from Synergy's playoff files.
    """
    box = box.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    box.index = box.index.astype("int64")
    sh = shots(season, slug)
    rt = playoff_shooter_rates(season) if slug == "playoffs" else shooter_rates(sh)
    a = sh[(sh["made"] == 1) & sh["passer"].notna()].copy()
    a["passer"] = a["passer"].astype("int64")
    a = a.join(rt.rename("rate"), on=["shooter", "zone"])
    a["w"] = 1.0 / a["rate"].fillna(a["rate"].median())
    sy = synergy(season, slug)
    fr = catch_foul_rate(synergy(season, "regular") if slug == "playoffs" else sy)
    a["f"] = a["shooter"].map(fr).fillna(fr.median())
    g = a.groupby("passer")
    n, S = g.size(), g["w"].sum()
    n3 = g["three"].sum()
    S3 = (a["w"] * a["three"]).groupby(a["passer"]).sum()
    out = pd.DataFrame(index=box.index)
    out["AST"] = box["AST"].astype(float)
    out["chance_ast"] = (S / n).reindex(out.index)
    c2 = ((S - S3) / (n - n3).where(n - n3 > 0)).reindex(out.index)
    c3 = (S3 / n3.where(n3 > 0)).reindex(out.index)
    sh3 = (n3 / n).reindex(out.index).fillna(0.0)
    out["foul_rate"] = ((a["f"] * a["w"]).groupby(a["passer"]).sum() / S).reindex(out.index)
    cov = coverage(sy, box["FGA"].astype(float))
    ob = onball_passouts(sy).mul(cov.reindex(onball_passouts(sy).index).fillna(1.0), axis=0)
    ob = ob.reindex(out.index).fillna(0.0)
    out["ob_fga"] = ob["FGA"]
    a3 = out["AST"] * sh3
    a2 = out["AST"] - a3
    o3 = (a3 - ob["FG3M"]).clip(lower=0.0)
    o2 = (a2 - (ob["FGM"] - ob["FG3M"])).clip(lower=0.0)
    out["oth_c"] = o2 * c2.fillna(c2.median()) + o3 * c3.fillna(c3.median())
    out["all_c"] = out["AST"] * out["chance_ast"].fillna(out["chance_ast"].median())
    out.loc[out["AST"] <= 0, ["oth_c", "all_c"]] = 0.0
    return out


def load_model(path: str = MODEL_PATH) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def foul_trips(season: str, slug: str = "regular") -> float:
    """The season's shooting-foul trips after a missed shot (and-ones excluded), from the play-by-play."""
    with open(os.path.join(_raw(season, slug), "nba_pbp_ft_values.json"), encoding="utf-8") as fh:
        return float(json.load(fh)["trips"])


def pin_total(x: pd.Series, floor: pd.Series, target: float) -> pd.Series:
    """x rescaled so it sums to target, each value at least its floor (the others share the rest)."""
    x, floor = x.fillna(0.0), floor.fillna(0.0).reindex(x.index).fillna(0.0)
    held = pd.Series(False, index=x.index)
    out = x.copy()
    for _ in range(50):
        free = x[~held].sum()
        if free <= 0:
            break
        k = (target - floor[held].sum()) / free
        out = (x * k).where(~held, floor)
        below = ~held & (out < floor)
        if not below.any():
            break
        held |= below
    return out


def estimate(inp: pd.DataFrame, season: str, model: dict | None = None, pin: bool = True,
             slug: str = "regular") -> pd.DataFrame:
    """CHANCES (shots after his passes) and FOULED (fouled passes) by PLAYER_ID, for all players of a season
    (inp from passer_inputs). pin=False leaves the fitted level (used when fitting). The playoffs are set
    to their own league level: NBA.com's playoff counts per assist and per foul trip, 2013-14 to 2022-23."""
    m = model or load_model()
    out = pd.DataFrame(index=inp.index)
    floor = m["ONBALL_FACTOR"] * inp["ob_fga"].fillna(0.0)
    if season >= SYNERGY_ONBALL_FIRST_SEASON:
        ch = m["ONBALL_FACTOR"] * inp["ob_fga"] + m["OTHER_FACTOR"] * inp["oth_c"]
    else:
        ch = np.maximum(m["ASSISTS_ONLY_FACTOR"] * inp["all_c"], floor)
    fr = inp["foul_rate"].fillna(inp["foul_rate"].median())
    fouled = (m["FOUL_FACTOR"] * fr * inp["all_c"]).fillna(0.0)
    if pin:
        ast = inp["AST"].fillna(0.0).sum()
        po = "_PLAYOFFS" if slug == "playoffs" else ""
        ch = pin_total(ch, floor, m["CHANCES_PER_ASSIST" + po] * ast)
        if fouled.sum() > 0:
            fouled = fouled * m["FOULED_PER_TRIP" + po] * foul_trips(season, slug) / fouled.sum()
    out["CHANCES"], out["FOULED"] = ch, fouled
    return out.fillna(0.0)
