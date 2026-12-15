"""
scripts/calculate/passing_split.py

Splits each passer's passing plays three ways (docs/playmaking_methodology.md, step 4):

  - On-ball:    passes out of his own isolation, pick-and-roll or post-up.
  - Transition: passes in the open court.
  - Connective: every other half-court pass (an off-ball play: he keeps an advantage moving).

The split is of his completed passes (potential assists and fouled passes); bad passes are added after.

Where Synergy counted them (seasons with synergy_playtypes, up to SYNERGY_LAST_SEASON), shots after passes:
  on-ball    = ONBALL_SHOT_TO_PA x Synergy's shots after his on-ball passes
  transition = Synergy's transition assists / the league's transition make rate
  connective = his shots after passes - on-ball - transition
each as a share of his shots after passes (completed passes less fouled passes) over the part of the season
Synergy saw (his Synergy games / his games). His fouled passes and his completed passes are split the same
way. (Synergy's possessions after his on-ball passes end in the receiver's shot, foul or turnover; its
turnovers there are the receivers', not his bad passes.)

Where Synergy didn't count them, each category's completed passes are predicted separately from what's
observed in every season (play types, play-by-play fast-break assists, box score, position, tracking inputs
whose counting didn't change in 2024-25), clamped at 0; each prediction's share of the three is stretched
around the league's on the log-odds scale (held within [floor, 1 - floor] first) so the shares vary as much
as Synergy's real ones without reaching zero, then rescaled. Coefficients and
stretch factors: config/passing_split_model.json (scripts/analysis/fit_passing_split.py).

Synergy's counts are put on the box score's footing: his on-ball counts x his box-score shots / Synergy's
(games the archive missed, 2005-06 to 2009-10), his transition assists x his box-score assists / Synergy's
(Synergy kept its own assist count before 2010-11).

Before SYNERGY_ONBALL_FIRST_SEASON Synergy's on-ball pass files count far fewer passes (config.py). There,
transition is counted as above; the half court is split by the predictions (on-ball over on-ball plus
connective), with his on-ball share never below Synergy's count.

2023-24: Synergy's files stop on March 20, 2024. Each share = f x counted share + (1 - f) x predicted
share, f = his games in Synergy's files / his games.

Bad passes, every season: transition = his transition turnovers that are bad passes (NBA.com); his half-court
bad passes split between on-ball and connective by his own play-type turnovers (the bad passes in his
isolation, pick-and-roll and post-up turnovers over those in his half-court play types other than Misc, as
the scoring side estimates them; build_season.bad_pass_evidence), padded toward the share his completed
passes and the league's bad-pass rates imply (_with_bad_passes).
"""

import json
import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from scripts.calculate.config import SYNERGY_ONBALL_FIRST_SEASON, BAD_PASS_SPLIT_PADDING  # noqa: E402

MODEL_PATH = os.path.join(REPO_ROOT, "config", "passing_split_model.json")
PLAY_TYPES = ["Isolation", "PRBallHandler", "PRRollman", "Postup", "Spotup", "Handoff", "Cut", "OffScreen",
              "OffRebound", "Misc", "Transition"]
CATS = ["onball", "transition", "connective"]
ONBALL = ["Isolation", "PRBallHandler", "Postup"]
OFFBALL_PT = ["Spotup", "OffScreen", "Handoff", "Cut", "PRRollman"]
SYNERGY_LAST_SEASON = "2023-24"
# Synergy's counted shots after his on-ball passes, put on the potential-assist basis (shots within one
# dribble, at the 2017-18 to 2023-24 camera level): the chance count's on-ball factor, fitted on 2013-14 to
# 2016-17 (scripts/analysis/fit_early_passing.py, config/early_passing_model.json).
with open(os.path.join(REPO_ROOT, "config", "early_passing_model.json"), encoding="utf-8") as _fh:
    ONBALL_SHOT_TO_PA = json.load(_fh)["ONBALL_FACTOR"]


def _raw(season, slug="regular"):
    return os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug)


def _ids(s: pd.Series) -> pd.Series:
    s = s.copy()
    s.index = s.index.astype("int64")
    return s


# ── Counted (Synergy) ─────────────────────────────────────────────────────────

def counted(season: str, slug: str = "regular") -> pd.DataFrame | None:
    """Synergy's counts by PLAYER_ID: ob_fga, ob_tov, tr_ast, games, all_ast (its assists), fga (its shots
    in the 11 play types); and the league transition make rate as attribute tr_make. None when the season
    has no Synergy files."""
    if season > SYNERGY_LAST_SEASON:
        return None
    pp = os.path.join(_raw(season, slug), "synergy_playtypes.parquet")
    ap = os.path.join(_raw(season, slug), "synergy_assists.parquet")
    tp = os.path.join(_raw(season, slug), "synergy_playtypes_team.parquet")
    if not (os.path.exists(pp) and os.path.exists(ap) and os.path.exists(tp)):
        return None
    sy = pd.read_parquet(pp)
    sy = sy[sy["PLAYER_ID"].notna()].copy()
    sy["PLAYER_ID"] = sy["PLAYER_ID"].astype("int64")
    g = sy.groupby(["PLAYER_ID", "PLAY_TYPE"])[["FGA", "TOV"]].sum().unstack(fill_value=0)
    fga = sum((g[("FGA", t + "WithPasses")] - g[("FGA", t)]).clip(lower=0) for t in ONBALL if ("FGA", t + "WithPasses") in g)
    tov = sum((g[("TOV", t + "WithPasses")] - g[("TOV", t)]).clip(lower=0) for t in ONBALL if ("TOV", t + "WithPasses") in g)
    # games: per team, the most games in any play type; summed over his teams
    games = sy.groupby(["PLAYER_ID", "TEAM_ID"])["GP"].max().groupby("PLAYER_ID").sum() if "TEAM_ID" in sy else \
        sy.groupby("PLAYER_ID")["GP"].max()
    a = pd.read_parquet(ap)
    a = a[a["PLAYER_ID"].notna()]
    by = a.groupby([a["PLAYER_ID"].astype("int64"), "SPLIT"])["AST"].sum().unstack(fill_value=0)
    tr_ast = by["Transition"] if "Transition" in by else pd.Series(0.0, index=by.index)
    all_ast = by["All"] if "All" in by else pd.Series(0.0, index=by.index)
    sfga = g["FGA"][[t for t in PLAY_TYPES if t in g["FGA"]]].sum(axis=1)
    out = pd.DataFrame({"ob_fga": fga, "ob_tov": tov}).join(tr_ast.rename("tr_ast"), how="outer")
    out = out.join(all_ast.rename("all_ast"), how="outer").join(sfga.rename("fga"), how="outer")
    out["games"] = games.reindex(out.index)
    out = out.fillna(0.0)
    tt = pd.read_parquet(tp)
    tt = tt[tt["PLAY_TYPE"] == "Transition"]
    if tt["FGA"].sum() <= 0:   # 2016-17 playoffs: no transition plays file; the regular season's rate
        tt = pd.read_parquet(os.path.join(_raw(season), "synergy_playtypes_team.parquet"))
        tt = tt[tt["PLAY_TYPE"] == "Transition"]
    out.attrs["tr_make"] = float(tt["FGM"].sum() / tt["FGA"].sum())
    return out


# ── Predicted ─────────────────────────────────────────────────────────────────

def features(season: str, slug: str, st: pd.DataFrame, total: pd.Series) -> pd.DataFrame:
    """Model inputs by PLAYER_ID. st: staging, one row per player, indexed by PLAYER_ID."""
    X = pd.DataFrame(index=_ids(total).index)
    g = lambda c: pd.to_numeric(st[c], errors="coerce").reindex(X.index).fillna(0.0) if c in st else pd.Series(0.0, index=X.index)
    X["total"] = _ids(total)
    X["assists"] = g("nba_trad__AST")
    X["DREB"], X["STL"] = g("nba_trad__DREB"), g("nba_trad__STL")
    pt = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging",
                                      f"{season}__{slug}__playtypes.parquet"))
    pt["PLAYER_ID"] = pt["PLAYER_ID"].astype("int64")
    p = pt.groupby(["PLAYER_ID", "PLAY_TYPE"])[["POSS", "TOV"]].sum().unstack(fill_value=0)
    for t in ONBALL + OFFBALL_PT + ["Transition"]:
        X[f"pt {t}"] = p[("POSS", t)].reindex(X.index).fillna(0.0) if ("POSS", t) in p else 0.0
    X["pt Transition TOV"] = p[("TOV", "Transition")].reindex(X.index).fillna(0.0) if ("TOV", "Transition") in p else 0.0
    sh = pd.read_parquet(os.path.join(_raw(season, slug), "nba_pbp_shots.parquet"))
    m = sh[(sh["made"] == 1) & sh["assist_id"].notna()]
    fb = m[m["qualifiers"].fillna("").astype(str).str.lower().str.contains("fastbreak")]
    X["fast-break assists"] = fb.groupby(fb["assist_id"].astype("int64")).size().reindex(X.index).fillna(0.0)
    pos_p = os.path.join(_raw(season, "regular"), "bbref_positions.parquet")
    b = pd.read_parquet(pos_p)
    b = b[b["is_total"].astype(bool) & b["PLAYER_ID"].notna()].drop_duplicates("PLAYER_ID")
    pos = pd.Series(b["position_index"].to_numpy(), index=b["PLAYER_ID"].astype("int64"))
    X["position"] = pos.reindex(X.index)
    X["position"] = X["position"].fillna(pos.median())
    tp = os.path.join(_raw(season, slug), "nba_touches.parquet")
    t = pd.read_parquet(tp).set_index("PLAYER_ID") if os.path.exists(tp) else pd.DataFrame()
    t.index = t.index.astype("int64")
    for c, name in (("ELBOW_TOUCHES", "elbow touches"), ("ELBOW_TOUCH_PASSES", "elbow-touch passes"),
                    ("PAINT_TOUCH_PASSES", "paint-touch passes"), ("FRONT_CT_TOUCHES", "front-court touches"),
                    ("DRIBBLES", "dribbles"), ("PASSES_MADE", "passes made")):
        X[name] = t[c].reindex(X.index).fillna(0.0) if c in t else 0.0
    return X


def load_model(path: str = MODEL_PATH) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def stretch_shares(S: pd.DataFrame, w: pd.Series, stretch: dict, floor: float) -> pd.DataFrame:
    """Each category's shares stretched around the league's (weighted by w) on the log-odds scale, so a low
    share gets lower but never reaches zero; each share is first held within [floor, 1 - floor] (a
    prediction can be exactly zero). Then rescaled to add up to 1."""
    out = {}
    for c in CATS:
        has = S[c].notna() & (w > 0)
        lg = float((S.loc[has, c] * w[has]).sum() / w[has].sum()) if has.any() else 1 / 3
        h = S[c].fillna(lg).clip(floor, 1 - floor)
        out[c] = 1 / (1 + np.exp(-(_logit(lg) + stretch[c] * (_logit(h) - _logit(lg)))))
    S = pd.DataFrame(out)
    return S.div(S.sum(axis=1), axis=0)


def _logit(p):
    return np.log(p / (1 - p))


def raw_shares(X: pd.DataFrame, coefs: dict) -> pd.DataFrame:
    """Each category predicted separately, clamped at 0, as shares of the three (NaN where all are 0)."""
    P = {}
    for c in CATS:
        co = coefs[c]
        y = pd.Series(co["const"], index=X.index, dtype=float)
        for f, b in co.items():
            if f != "const":
                y = y + b * X[f]
        P[c] = y.clip(lower=0.0)
    P = pd.DataFrame(P)
    tot = P.sum(axis=1)
    return P.div(tot.where(tot > 0), axis=0)


def predicted_shares(X: pd.DataFrame, model: dict) -> pd.DataFrame:
    """Each category predicted separately, clamped at 0, shares stretched around the league's, rescaled."""
    return stretch_shares(raw_shares(X, model["coefs"]), X["total"], model["stretch"], model["floor"])


# ── Split ─────────────────────────────────────────────────────────────────────

def split(season: str, slug: str, st: pd.DataFrame, total: pd.Series, tr_tovs: pd.Series,
          hc_tovs: pd.Series, model: dict | None = None, rs_shares: pd.DataFrame | None = None,
          fouled: pd.Series | None = None, bad_evidence: pd.DataFrame | None = None) -> pd.DataFrame:
    """
    Plays and bad passes in each category, by PLAYER_ID.

    st: staging, one row per player, indexed by PLAYER_ID. total: his passing plays (completed passes and
    bad passes). tr_tovs / hc_tovs: his transition / half-court bad passes. fouled: his fouled passes (part of
    his completed passes). bad_evidence: his bad passes in his play types (columns ob, all;
    build_season.bad_pass_evidence).
    Returns columns ob_plays, tr_plays, cn_plays, ob_tovs, tr_tovs, cn_tovs, counted_frac.
    The playoffs (slug "playoffs", Synergy's playoff counts): where a prediction is needed, his regular-season
    shares of completed passes (rs_shares, columns CATS; league shares where he has none) stand in for it.
    """
    total, tr_tovs, hc_tovs = _ids(total).fillna(0.0), _ids(tr_tovs), _ids(hc_tovs)
    idx = total.index
    tr_tovs, hc_tovs = tr_tovs.reindex(idx).fillna(0.0), hc_tovs.reindex(idx).fillna(0.0)
    fouled = _ids(fouled).reindex(idx).fillna(0.0) if fouled is not None else pd.Series(0.0, index=idx)
    comp = (total - tr_tovs - hc_tovs).clip(lower=0.0)
    shots = (comp - fouled).clip(lower=0.0)
    cnt = counted(season, slug)
    f = pd.Series(0.0, index=idx)
    obs = pd.DataFrame(0.0, index=idx, columns=CATS)
    if cnt is not None:
        c = cnt.reindex(idx).fillna(0.0)
        gp = pd.to_numeric(st["nba_trad__GP"], errors="coerce").reindex(idx) if "nba_trad__GP" in st else None
        f = (c["games"] / gp).clip(0, 1).fillna(0.0) if gp is not None and season == SYNERGY_LAST_SEASON \
            else pd.Series(1.0, index=idx)
        f = f.where(comp > 0, 0.0)
        if season != SYNERGY_LAST_SEASON:   # on the box score's footing (module docstring)
            box = lambda col: pd.to_numeric(st[col], errors="coerce").reindex(idx) if col in st else None
            bf, ba = box("nba_trad__FGA"), box("nba_trad__AST")
            if bf is not None:
                c["ob_fga"] = c["ob_fga"] * (bf / c["fga"].where(c["fga"] > 0)).clip(lower=1.0).fillna(1.0)
            if ba is not None:
                c["tr_ast"] = c["tr_ast"] * (ba / c["all_ast"].where(c["all_ast"] > 0)).fillna(1.0)
        base = (shots * f).where(shots * f > 0)
        sh_ob = (ONBALL_SHOT_TO_PA * c["ob_fga"] / base).fillna(0.0)
        sh_tr = (c["tr_ast"] / cnt.attrs["tr_make"] / base).fillna(0.0)
        over = (sh_ob + sh_tr).clip(lower=1.0)
        obs["onball"], obs["transition"] = sh_ob / over, sh_tr / over
        obs["connective"] = 1.0 - obs["onball"] - obs["transition"]
    onball_floor_only = cnt is not None and season < SYNERGY_ONBALL_FIRST_SEASON
    need_pred = (f < 1.0) | onball_floor_only
    pred = pd.DataFrame(np.nan, index=idx, columns=CATS)
    if need_pred.any() and rs_shares is not None:
        pred = rs_shares.reindex(idx).fillna(rs_shares.mean())
        pred = pred.div(pred.sum(axis=1), axis=0)
    elif need_pred.any():
        model = model or load_model()
        X = features(season, slug, st, comp)
        pred = predicted_shares(X, model)
    if onball_floor_only:
        # Transition counted; the half court split by the predictions, on-ball never below Synergy's count
        hc_pred = (pred["onball"] / (pred["onball"] + pred["connective"]).where(lambda x: x > 0)).fillna(0.5)
        hc_share = 1.0 - obs["transition"]
        obs["onball"] = np.maximum(hc_pred * hc_share, obs["onball"]).clip(upper=hc_share)
        obs["connective"] = hc_share - obs["onball"]
    S = obs.mul(f, axis=0) + pred.fillna(0.0).mul(1.0 - f, axis=0)
    return _with_bad_passes(S, comp, tr_tovs, hc_tovs, bad_evidence, f)


def _with_bad_passes(S: pd.DataFrame, comp: pd.Series, tr_tovs: pd.Series, hc_tovs: pd.Series,
                     bad_evidence: pd.DataFrame | None, f) -> pd.DataFrame:
    """Completed passes by category (shares S of comp) plus bad passes: transition as counted; the half
    court's split on-ball / connective by his play-type evidence padded toward his expected share.
    Expected share = his completed on-ball passes x q over (that + his completed connective passes), q the
    league's on-ball bad passes per completed pass over its connective ones, set so the league's expected
    share matches its evidence. Padded share = (his on-ball evidence + BAD_PASS_SPLIT_PADDING x expected) /
    (his evidence + BAD_PASS_SPLIT_PADDING)."""
    idx = comp.index
    out = pd.DataFrame(index=idx)
    ob_c, tr_c, cn_c = S["onball"] * comp, S["transition"] * comp, S["connective"] * comp
    if bad_evidence is not None:
        ev = _ids(bad_evidence["ob"]).reindex(idx).fillna(0.0), _ids(bad_evidence["all"]).reindex(idx).fillna(0.0)
    else:
        ev = pd.Series(0.0, index=idx), pd.Series(0.0, index=idx)
    e_ob, e_all = ev
    hc_c = ob_c + cn_c
    has = (e_all > 0) & (hc_c > 0)
    if has.any() and e_all[has].sum() > 0:
        lg = float(e_ob[has].sum() / e_all[has].sum())
        lo, hi = 1e-3, 1e3
        for _ in range(80):
            q = float(np.sqrt(lo * hi))
            p = ob_c[has] * q / (ob_c[has] * q + cn_c[has])
            if float((p * e_all[has]).sum() / e_all[has].sum()) > lg:
                hi = q
            else:
                lo = q
    else:
        q, lg = 1.0, 0.5
    p = (ob_c * q / (ob_c * q + cn_c).where(hc_c > 0)).fillna(lg).clip(0.01, 0.99)
    k = BAD_PASS_SPLIT_PADDING
    share = ((e_ob + k * p) / (e_all + k)).clip(0.0, 1.0)
    out["ob_tovs"] = hc_tovs * share
    out["cn_tovs"] = hc_tovs - out["ob_tovs"]
    out["tr_tovs"] = tr_tovs
    out["ob_plays"] = ob_c + out["ob_tovs"]
    out["cn_plays"] = cn_c + out["cn_tovs"]
    out["tr_plays"] = tr_c + tr_tovs
    out["counted_frac"] = f
    return out


def connective_ratio(season: str, default: float) -> float:
    """League points per possession on catch plays not set up by an on-ball pass, over points per
    possession after an on-ball pass (Synergy); default in seasons without Synergy or without full on-ball
    pass files (before SYNERGY_ONBALL_FIRST_SEASON)."""
    pp = os.path.join(_raw(season), "synergy_playtypes.parquet")
    if season > SYNERGY_LAST_SEASON or season < SYNERGY_ONBALL_FIRST_SEASON or not os.path.exists(pp):
        return default
    g = pd.read_parquet(pp).groupby("PLAY_TYPE")[["POSS", "PTS"]].sum()
    if not all(t + "WithPasses" in g.index for t in ONBALL):
        return default
    ob = sum(g.loc[t + "WithPasses"] - g.loc[t] for t in ONBALL)
    catch = g.loc[[t for t in OFFBALL_PT if t in g.index]].sum()
    cn = catch - ob
    if ob["POSS"] <= 0 or cn["POSS"] <= 0:
        return default
    return float((cn["PTS"] / cn["POSS"]) / (ob["PTS"] / ob["POSS"]))


def split_from_shares(total: pd.Series, shares: pd.DataFrame, tr_tovs: pd.Series,
                      hc_tovs: pd.Series, bad_evidence: pd.DataFrame | None = None) -> pd.DataFrame:
    """The playoffs: his regular-season shares of completed passes (columns CATS, league shares where he has
    none) applied to his playoff completed passes; bad passes as in split()."""
    total = _ids(total).fillna(0.0)
    idx = total.index
    S = shares.reindex(idx)
    S = S.fillna(shares.mean())
    S = S.div(S.sum(axis=1), axis=0)
    tr_tovs, hc_tovs = _ids(tr_tovs).reindex(idx).fillna(0.0), _ids(hc_tovs).reindex(idx).fillna(0.0)
    comp = (total - tr_tovs - hc_tovs).clip(lower=0.0)
    return _with_bad_passes(S, comp, tr_tovs, hc_tovs, bad_evidence, 0.0)
