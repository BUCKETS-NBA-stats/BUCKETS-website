"""
scripts/analysis/fit_early_passing.py

Fits the factors of the early-season passing estimate (scripts/stage/early_passing.py) on the first camera
seasons, FIT_SEASONS, where NBA.com counted the same things for real:

  - ONBALL_FACTOR, OTHER_FACTOR: shots after his passes = a x Synergy's on-ball shots + b x chances on his
    other assists, fitted to NBA.com's potential assists put on the common camera level (x the era factor,
    config.potential_ast_factor) less his free-throw assists, by relative least squares, on passers with
    MIN_AST+ box-score assists.
  - ASSISTS_ONLY_FACTOR: the same from his assists alone (seasons before SYNERGY_ONBALL_FIRST_SEASON).
  - CHANCES_PER_ASSIST: the league level each early season is set to, NBA.com's era-corrected shots after
    a pass per box-score assist, every player, CHECK_SEASONS pooled.
  - CHANCES_PER_ASSIST_PLAYOFFS, FOULED_PER_TRIP_PLAYOFFS: the same from the playoffs, CHECK_SEASONS.
  - FOULED_PER_TRIP: fouled passes (free-throw assists as credited, so 2017-18 and 2018-19 scaled up) per
    shooting-foul trip after a missed shot in the play-by-play, CHECK_SEASONS pooled.
  - FOUL_FACTOR: fouled passes = c x his shooters' foul rate x his chances, fitted to NBA.com's free-throw
    assists by least squares weighted 1 / sqrt(count, at least 10).
  - For the league's share of assisted points within one dribble (compute_pct_ast_pts.py), the parts that
    need tracking: transition's catch-and-shoot share of makes (its average over FIT_SEASONS), and how
    often catch-and-shoot and pull-up makes are threes, relative to Synergy's spot-up and isolation plus
    pick-and-roll makes that season (average ratio over FIT_SEASONS).

Writes config/early_passing_model.json and prints how well the estimate does, season by season, for every
season with NBA.com's counts and Synergy's files (2013-14 to 2022-23).

Usage: python scripts/analysis/fit_early_passing.py
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import potential_ast_factor, FT_AST_CREDIT_SCALE  # noqa: E402
from scripts.stage import early_passing as ep                   # noqa: E402

FIT_SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17"]
CHECK_SEASONS = [f"{y}-{str(y + 1)[2:]}" for y in range(2013, 2023)]
MIN_AST = 100


def playoff_levels() -> tuple[float, float]:
    """NBA.com's playoff shots after a pass per box-score assist, and fouled passes per foul trip after a
    missed shot, CHECK_SEASONS pooled (era-corrected and credited as in the regular season)."""
    T = AST = FT = TRIPS = 0.0
    for s in CHECK_SEASONS:
        st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{s}__playoffs.parquet"))
        st = st.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
        ft = (st["nba_pass__AST_ADJ"] - st["nba_pass__AST"] - st["nba_pass__SECONDARY_AST"]).fillna(0.0).clip(lower=0.0)
        T += (st["nba_pass__POTENTIAL_AST"].fillna(0.0) * potential_ast_factor(s) - ft).sum()
        AST += st["nba_trad__AST"].fillna(0.0).sum()
        FT += ft.sum() * FT_AST_CREDIT_SCALE.get(s, 1.0)
        TRIPS += ep.foul_trips(s, "playoffs")
    return T / AST, FT / TRIPS


def season_frame(season: str) -> pd.DataFrame:
    st = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    st = st.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    box = pd.DataFrame({"PLAYER_ID": st["PLAYER_ID"].astype("int64"), "AST": st["nba_trad__AST"].astype(float),
                        "FGA": st["nba_trad__FGA"].astype(float)})
    inp = ep.passer_inputs(season, box)
    s = st.set_index(st["PLAYER_ID"].astype("int64"))
    ft = (s["nba_pass__AST_ADJ"] - s["nba_pass__AST"] - s["nba_pass__SECONDARY_AST"]).fillna(0.0).clip(lower=0.0)
    inp["PA"] = s["nba_pass__POTENTIAL_AST"].reindex(inp.index).fillna(0.0) * potential_ast_factor(season)
    inp["FT_AST"] = ft.reindex(inp.index).fillna(0.0)
    inp["FT_CREDIT"] = inp["FT_AST"] * FT_AST_CREDIT_SCALE.get(season, 1.0)
    inp["season"] = season
    return inp.reset_index()


def main() -> int:
    ALL = pd.concat([season_frame(s) for s in CHECK_SEASONS], ignore_index=True)
    ALL["T"] = ALL["PA"] - ALL["FT_AST"]
    per_ast = ALL["T"].sum() / ALL["AST"].sum()
    fouled_per_trip = ALL["FT_CREDIT"].sum() / sum(ep.foul_trips(s) for s in CHECK_SEASONS)
    po_ch, po_fo = playoff_levels()
    D = ALL[(ALL["AST"] >= MIN_AST) & (ALL["T"] > 0)].copy()
    F = D[D["season"].isin(FIT_SEASONS)]
    X = np.c_[F["ob_fga"] / F["T"], F["oth_c"] / F["T"]]
    a, b = np.linalg.lstsq(X, np.ones(len(F)), rcond=None)[0]
    x1 = F["all_c"] / F["T"]
    b1 = float(x1.sum() / (x1 * x1).sum())
    Ff = F.dropna(subset=["foul_rate"])
    y = Ff["FT_AST"].to_numpy(float)
    x = (Ff["foul_rate"] * Ff["all_c"]).to_numpy(float)
    W = 1 / np.sqrt(np.maximum(y, 10))
    c = float(np.linalg.lstsq((x * W)[:, None], y * W, rcond=None)[0][0])
    tr_cs, cs3, pu3 = [], [], []
    for s in FIT_SEASONS:
        R = os.path.join(REPO_ROOT, "assets", "data", "raw", s, "regular")
        with open(os.path.join(R, "pct_ast_pts_in_pa.json"), encoding="utf-8") as fh:
            tr_cs.append(json.load(fh)["intermediate"]["transition_cs_fraction"])
        with open(os.path.join(R, "nba_tracking_shots.json"), encoding="utf-8") as fh:
            trk = json.load(fh)["values"]
        sy = ep.synergy(s).groupby("PLAY_TYPE")[["FGM", "FG3M"]].sum()
        sp, cr = sy.loc["Spotup"], sy.loc[["Isolation", "PRBallHandler"]].sum()
        cs3.append((trk["CS_FG3M"] / trk["CS_FGM"]) / (sp["FG3M"] / sp["FGM"]))
        pu3.append((trk["PU_FG3M"] / trk["PU_FGM"]) / (cr["FG3M"] / cr["FGM"]))
    model = {"ONBALL_FACTOR": round(float(a), 4), "OTHER_FACTOR": round(float(b), 4),
             "ASSISTS_ONLY_FACTOR": round(b1, 4), "FOUL_FACTOR": round(c, 4),
             "CHANCES_PER_ASSIST": round(float(per_ast), 4), "FOULED_PER_TRIP": round(float(fouled_per_trip), 4),
             "CHANCES_PER_ASSIST_PLAYOFFS": round(po_ch, 4), "FOULED_PER_TRIP_PLAYOFFS": round(po_fo, 4),
             "FIT_SEASONS": FIT_SEASONS, "SHOOTER_TOPUP": ep.SHOOTER_TOPUP, "FOUL_TOPUP": ep.FOUL_TOPUP,
             "MIN_AST": MIN_AST,
             "TRANSITION_CS_FRACTION": round(float(np.mean(tr_cs)), 4),
             "CS_THREE_SHARE_TO_SPOTUP": round(float(np.mean(cs3)), 4),
             "PU_THREE_SHARE_TO_CREATE": round(float(np.mean(pu3)), 4)}
    with open(ep.MODEL_PATH, "w", encoding="utf-8") as fh:
        json.dump(model, fh, indent=2)
    print("factors:", model)

    parts = []
    for s, x in ALL.groupby("season"):
        E = ep.estimate(x.set_index("PLAYER_ID"), s, model)
        parts.append(E.add_prefix("pin_").reset_index().assign(season=s))
    D = D.merge(pd.concat(parts), on=["season", "PLAYER_ID"], how="left")
    D["CHANCES"], D["FOULED"] = D["pin_CHANCES"], D["pin_FOULED"]
    D["est"] = D["CHANCES"] + D["FOULED"]
    rows = []
    for s, m in D.groupby("season"):
        e = m["est"] / m["PA"] - 1
        h = m["AST"] >= 300
        rows.append({"season": s, "passers": len(m), "level": m["est"].sum() / m["PA"].sum() - 1,
                     "typical miss": e.abs().median(), "worst 10%": e.abs().quantile(0.9),
                     "typical miss 300+": e[h].abs().median(),
                     "fouled level": m["FOULED"].sum() / max(m["FT_AST"].sum(), 1) - 1})
    print(pd.DataFrame(rows).round(3).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
