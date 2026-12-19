"""
Part D. Shot quality: the current season's shot-quality (xFG) inputs and what the method does with them.
NBA.com's shot quality starts in 2025-26 and is downloaded every night, so these check new data each day.
"""

import json
import os

import pandas as pd

import scripts.calculate.build_season as bs
import scripts.calculate.passer_shooter_split as pss
import scripts.calculate.shot_quality as sq
from scripts.calculate.config import build_config

from .core import POSS_MIN, STAGING_DIR, RAW_DIR, check

P = "D"


def run(season: str):
    raw = os.path.join(RAW_DIR, season, "regular")
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    if season < cfg["XFG_FIRST_SEASON"]:
        return
    sq_path = os.path.join(raw, "nba_shot_quality.parquet")
    if not check(P, f"{season}: raw nba_shot_quality.parquet present", os.path.exists(sq_path), sq_path):
        return
    with open(os.path.join(raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as fh:
        pct = json.load(fh)
    bs.passing_config(cfg, season, pct["values"]["PCT_AST_PTS_IN_PA"])
    stg = bs.compute_scoring_share_of_tov(pd.read_parquet(os.path.join(STAGING_DIR, f"{season}__regular.parquet")))
    pt1a = {pt["slug"]: bs.phase1a_playtype(stg, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, _ = bs.phase2_transition(stg, cfg)
    shots = sq.load_shot_quality(sq_path)
    spl = pss.split(shots, cfg)
    est = sq.shot_quality_estimate(shots, cfg, shooters_part=spl["shooters_part"])
    p3, a3 = bs.phase3a_passing(stg, pt1a, pt2, cfg, shot_quality=est)
    p3 = p3[p3["playmaking_plays_ex_tov"] > 0]

    # Padding each passer's points per pass toward his shot-quality target keeps the league's average
    w = p3["playmaking_plays_ex_tov"]
    tavg = float((p3["pppa_target"] * w).sum() / w.sum())
    check(P, f"{season}: shot-quality target averages the league's points per pass (weighted by passes)",
          abs(tavg - a3["LG_AVG_PPPA"]) < 1e-9, f"target average {tavg:.6f}, league {a3['LG_AVG_PPPA']:.6f}")

    lo = p3[["actual_pppa", "pppa_target"]].min(axis=1) - 1e-9
    hi = p3[["actual_pppa", "pppa_target"]].max(axis=1) + 1e-9
    out = (p3["pppa_padded"] < lo) | (p3["pppa_padded"] > hi)
    poss = stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["pbp__OffPoss"]
    sd = float(p3.set_index("PLAYER_ID")["pppa_target"][poss.reindex(p3["PLAYER_ID"]).fillna(0).to_numpy() >= POSS_MIN].std())
    check(P, f"{season}: padded points per pass lie between actual and target; target spread (SD, Poss >= "
             f"{POSS_MIN}) in [0.005, 0.15]", not out.any() and 0.005 <= sd <= 0.15,
          [f"{int(out.sum())} passers outside, e.g. {p3.loc[out, 'Player'].head(3).tolist()}" if out.any() else "",
           f"target SD {sd:.4f}"])

    # Passer/shooter split: each part nets to zero across the league
    fp, sp = float(spl["from_passers"].to_numpy().sum()), float(spl["shooters_part"].sum())
    check(P, f"{season}: passers' and shooters' parts of shot quality each net to zero",
          abs(fp) < 1e-6 and abs(sp) < 1e-6, f"passers {fp:+.2e}, shooters {sp:+.2e}")

    # Spreading the passers' part across play types keeps each shooter's points (players with no play-type
    # row: under 10% of it unspread)
    w8 = pss.playtype_weights(pct["intermediate"]["transition_cs_fraction"])
    s1 = stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    s1 = s1.set_index(s1["PLAYER_ID"].astype("int64"))
    fgm = pd.DataFrame({k: s1[f"nba_pt_{k}__FGM"] for k in w8})
    adj, _ = pss.spread(spl["from_passers"], fgm, fgm.notna(), w8)
    diff = (adj.sum(axis=1) - spl["from_passers"].sum(axis=1)).abs()
    norow = ~fgm.notna().reindex(diff.index).fillna(False).any(axis=1)
    moved = float(spl["from_passers"].abs().to_numpy().sum())
    worst = float(diff[~norow].max()) if (~norow).any() else 0.0
    check(P, f"{season}: shot quality from passers is kept when spread across play types",
          worst < 1e-6 and float(diff[norow].sum()) <= 0.10 * moved,
          f"players with rows: largest gap {worst:.2e}; unspread {float(diff[norow].sum()):.2f} of {moved:.1f} points")
