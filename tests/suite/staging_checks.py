"""
Part B. Staging: each season's merged inputs (assets/data/staging), before any calculation.
"""

import os

import numpy as np
import pandas as pd

import scripts.calculate.build_season as bs
from scripts.calculate.config import FILL_SYNERGY, FILL_SYNERGY_PLAYOFFS

from .core import STAGING_DIR, Season, check, staging

P = "B"
SLUGS = [pt["slug"] for pt in bs.PLAYTYPES] + ["transition"]
TOL_BOX = 1.5   # NBA.com's game log (the fill's box score per team) and its season totals differ by a stat
                # correction or so for a few players
K3 = ["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]


def run(seasons: list[Season]):
    for s in seasons:
        if not os.path.exists(s.staging_path):
            check(P, f"{s.key}: staging file exists", False, s.staging_path)
            continue
        box_sums(s)
        playtype_table(s)


def box_sums(s: Season):
    """Each player's play types add up to his box score: staging fills the play types NBA.com doesn't list
    (from the Synergy archive or estimated), so his FGA, FGM, turnovers and points are all accounted for."""
    st = staging(s).dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    st = st[st["nba_pt_spotup__POSS"].notna()]
    bad = []
    for stat, box, extra in (("FGA", "nba_trad__FGA", None), ("FGM", "nba_trad__FGM", None),
                             ("TOV", "nba_trad__TOV", None), ("PTS", "nba_trad__PTS", "nba_ft__OUTSIDE_FTM")):
        tot = sum(st[f"nba_pt_{k}__{stat}"].fillna(0) for k in SLUGS)
        if extra:
            tot = tot + st[extra].fillna(0)
        gap = tot - st[box].astype(float)
        for i in np.flatnonzero(gap.abs().to_numpy() > TOL_BOX):
            bad.append(f"{st['Player'].iloc[i]}: {stat} play types {tot.iloc[i]:.1f}, box score "
                       f"{float(st[box].iloc[i]):.0f}")
    check(P, f"{s.key}: each player's play types add up to his box score (FGA, FGM, TOV, PTS within "
             f"{TOL_BOX})", not bad, bad)


def playtype_table(s: Season):
    """The play-type table behind staging: rows from the Synergy archive, re-filed turnovers, estimates."""
    mode = (FILL_SYNERGY_PLAYOFFS if s.playoffs else FILL_SYNERGY).get(s.season)
    path = os.path.join(STAGING_DIR, f"{s.season}__{s.slug}__playtypes.parquet")
    if mode is None:
        return
    if not os.path.exists(path):
        check(P, f"{s.key}: play-type table exists", False, path)
        return
    pt = pd.read_parquet(path)

    if mode == "full":
        # Synergy archive season: nothing estimated, and every row NBA.com doesn't list equals Synergy's
        n_est = int((pt["SOURCE"] == "filled").sum())
        check(P, f"{s.key}: no estimated play-type rows (Synergy archive season)", n_est == 0,
              f"{n_est} rows estimated" if n_est else "")
        raw = os.path.join(s.raw, "synergy_playtypes.parquet")
        if os.path.exists(raw):
            syn = pd.read_parquet(raw)
            syn = syn[syn["PLAYER_ID"].notna()].astype({"PLAYER_ID": "int64"}).set_index(K3)["POSS"]
            frm = pt[pt["SOURCE"] == "synergy"].set_index(K3)["POSS"]
            # Turnovers re-filed onto catch plays (scripts/stage/refile_turnovers.py) brought their
            # possessions; the archive is compared with the rows before that
            if "REFILED" in pt.columns:
                frm = frm - pt[pt["SOURCE"] == "synergy"].set_index(K3)["REFILED"].fillna(0.0)
            # Before the remainder spread the rows equal Synergy's exactly. The spread moves them by his last
            # 1-2 box-score shots, in proportion (so 3 plays or 2% of the row), plus whatever his NBA.com rows
            # fall short of Synergy's for the same play types (an NBA.com row is kept unless it misses games
            # Synergy's covers).
            lst = pt[pt["SOURCE"].isin(["listed", "kept"])].set_index(K3)["POSS"]
            short = ((syn.reindex(lst.index).astype(float) - lst).clip(lower=0).groupby(level=[0, 1]).sum())
            base = syn.reindex(frm.index).astype(float)
            # Where his rows all come from the archive (every row before 2013-14), the fill scales them in
            # proportion to his box score, so each row is checked against Synergy's x one factor per player
            # and team (his rows from the archive / Synergy's)
            k2 = frm.index.droplevel(2)
            ratio = frm.groupby(level=[0, 1]).sum() / base.groupby(level=[0, 1]).sum()
            only = ~k2.isin(lst.index.droplevel(2))
            base = base * np.where(only, ratio.reindex(k2).fillna(1.0).to_numpy(), 1.0)
            allow = np.maximum(3, 0.02 * base.to_numpy()) + short.reindex(k2).fillna(0.0).to_numpy()
            err = (frm - base).abs()
            bad = [f"player {k[0]} team {k[1]} {k[2]}: {frm[k]:.1f} vs archive {base[k]:.1f}"
                   for k in err.index[err.to_numpy() > allow]]
            check(P, f"{s.key}: rows from the Synergy archive within 3 plays or 2% of it (plus his NBA.com "
                     f"rows' shortfall)", not bad, bad)

    if "REFILED" in pt.columns:
        # Re-filing moves turnovers (each with its possession) between his play types: his totals stay,
        # nothing goes below zero, and catch plays only take
        net = pt.groupby(["PLAYER_ID", "TEAM_ID"])["REFILED"].sum().abs()
        neg = int(((pt["TOV"] < -1e-9) | (pt["POSS"] < -1e-9)).sum())
        cat = pt[pt["PLAY_TYPE"].isin(["Spotup", "OffScreen", "Handoff", "Cut", "PRRollman"])]
        gave = int((cat["REFILED"] < -1e-9).sum())
        check(P, f"{s.key}: re-filed turnovers keep his totals; no row below zero; catch plays only take",
              float(net.max()) < 1e-6 and neg == 0 and gave == 0,
              [f"largest change to a player's total {net.max():.4f}", f"{neg} rows below zero",
               f"{gave} catch-play rows gave turnovers away"])

    if mode != "full":
        # Seasons NBA.com lists, filled to the archive's cutoff: no estimated row ends below Synergy's count
        f = pt[pt["SOURCE"] == "filled"]
        short = (f["FLOOR_POSS"] - f["POSS"]).clip(lower=0)
        check(P, f"{s.key}: estimated play-type rows at or above Synergy's count to its cutoff",
              float(short.sum()) < 20 and float(short.max() if len(short) else 0) < 1,
              f"{int((short > 0.01).sum())} rows short by {short.sum():.1f} plays in all, max {short.max():.2f}")
