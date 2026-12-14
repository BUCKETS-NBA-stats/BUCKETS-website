"""
scripts/analysis/onball_volume_analysis.py

Analysis for step 9 of docs/2026-12-03_baseline_refinement_plan.md (on-ball volume rebuild):

  1. Value of displaced on-ball plays. We rank every on-ball player-season by its net value per
     on-ball play with luck removed (empirical Bayes), lay the league's on-ball plays out from
     least to most efficient, and read off the value of the k-th play of a team's on-ball load
     (in plays per 75 possessions).
  2. Fraction of on-ball volume due to the player: covariance of excess volume (plays per 75
     above the equal share) in consecutive seasons, movers vs stayers, as in step 5 (method 1).
  3. What the result implies for PC: the volume part of the on-ball baseline per player,
     against the curve and share the pipeline uses now (scripts/calculate/config.py).

Luck removal combines up to three seasons of a player's on-ball results (LUCK_WEIGHTS); in a held-out test of
predicting next season's gap, three seasons with these weights did as well as any number of seasons (1 to 5)
or weights tried.

On-ball plays = ISO, PnR ball handler, post-up and misc scoring plays + on-ball passing plays (out of his
isolation, pick-and-roll and post-ups; connective passing is an off-ball play, scripts/calculate/passing_split.py).
Net value per play = (points + CTG_TOV_PENALTY * turnovers) / plays, actual passing points
(not padded), so the luck removal sees the raw spread.

Output: docs/onball_volume_results.md, scripts/analysis/onball_volume_figures/*.png
Analysis only. Does NOT modify the pipeline.
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config, OB_VOLUME_CURVE, OB_VOLUME_SHARE

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "onball_volume_results.md")
FIG_DIR = os.path.join(os.path.dirname(__file__), "onball_volume_figures")
CACHE = os.path.join(os.path.dirname(__file__), "credit_curve_cache", "seasons.parquet")
SEASONS = ["2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20", "2020-21",
           "2021-22", "2022-23", "2023-24", "2024-25", "2025-26"]
REPORT_SEASON = "2024-25"
POSS_MIN = 600
MIN_PLAYS = 50          # player-seasons with fewer on-ball plays are left out of the luck fit and ranking
TAU_CAP = 20            # real spread narrows with on-ball plays per 75 up to here, flat above
LUCK_WEIGHTS = (1.0, 0.7, 0.5)   # how much this season, the one before and the one before that count
N_BOOT = 500
SEED = 7


# ── Data ──────────────────────────────────────────────────────────────────────

def season_frame(season: str) -> tuple[pd.DataFrame, dict]:
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    df = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    with open(os.path.join(raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as f:
        cfg["PCT_AST_PTS_IN_PA"] = json.load(f)["values"]["PCT_AST_PTS_IN_PA"]
    df = bs.compute_scoring_share_of_tov(df)
    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr = bs.phase2_transition(df, cfg)
    bs.passing_config(cfg, season, cfg["PCT_AST_PTS_IN_PA"], df)
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg)
    pt3b = bs.phase3b_passing(pt3a, tr["TR_PPP_RATIO"], cfg, agg3a["CN_PPP_RATIO"])
    ob = bs.onball_averages(pt1a, pt3b, cfg)
    pt3b = bs.hc_playmaking_pab(pt3b, ob, cfg)
    pen = cfg["CTG_TOV_PENALTY"]

    parts = []
    for s in bs._ON_BALL_SCORING_SLUGS:
        if s in pt1a:
            parts.append(pt1a[s][["PLAYER_ID", "pts", "scoring_tovs", "scoring_plays"]]
                         .rename(columns={"scoring_tovs": "tovs", "scoring_plays": "plays"}))
    sc = pd.concat(parts).groupby("PLAYER_ID", as_index=False).sum()
    sc = sc.rename(columns={"pts": "sc_pts", "tovs": "sc_tovs", "plays": "sc_plays"})
    pm = pt3b[["PLAYER_ID", "est_ob_pm_pts", "ob_playmaking_tovs", "est_ob_pm_plays", "ob_playmaking_pab"]]
    pm = pm.rename(columns={"est_ob_pm_pts": "pm_pts", "ob_playmaking_tovs": "pm_tovs",
                            "est_ob_pm_plays": "pm_plays", "ob_playmaking_pab": "pm_pc_padded"})
    m = sc.merge(pm, on="PLAYER_ID", how="outer").fillna(0.0)
    base = (df[["PLAYER_ID", "Player", "pbp__OffPoss"]].dropna(subset=["PLAYER_ID"])
            .drop_duplicates("PLAYER_ID").rename(columns={"pbp__OffPoss": "poss"}))
    m = m.merge(base, on="PLAYER_ID", how="left")
    m = m[m["poss"] > 0].copy()
    m["PLAYER_ID"] = m["PLAYER_ID"].astype("int64")
    m["plays"] = m["sc_plays"] + m["pm_plays"]
    m["net"] = m["sc_pts"] + m["pm_pts"] + pen * (m["sc_tovs"] + m["pm_tovs"])
    m["rel"] = m["net"] / m["plays"].clip(lower=1e-9) - ob["OB_NET_PPP"]       # per play, vs on-ball average
    # The pipeline's on-ball PC (passing padded) for comparison
    m["pc_pipeline"] = (m["sc_pts"] + pen * m["sc_tovs"] - m["sc_plays"] * ob["OB_NET_PPP"]) + m["pm_pc_padded"]
    m["n75"] = 75 * m["plays"] / m["poss"]
    m["season"] = season
    lg_plays = m["plays"].sum()
    E = 75 * lg_plays / df["pbp__OffPoss"].sum()   # equal share: every player on the court takes 1/5
    m["E"] = E
    return m, {"season": season, "E": E, "T": 5 * E, **ob, "pen": pen}


def load_all() -> tuple[pd.DataFrame, pd.DataFrame]:
    frames, info = [], []
    for s in SEASONS:
        m, i = season_frame(s)
        frames.append(m); info.append(i)
        print(f"[INFO] {s}: {len(m)} players, equal share {i['E']:.2f} per 75, on-ball net {i['OB_NET_PPP']:.3f}")
    return pd.concat(frames, ignore_index=True), pd.DataFrame(info).set_index("season")


# ── 1. Luck removal and the displaced-value curve ────────────────────────────

def season_pairs(S: pd.DataFrame, min_plays: int = MIN_PLAYS) -> pd.DataFrame:
    """The same player in consecutive seasons, both with at least min_plays on-ball plays."""
    idx = {s: i for i, s in enumerate(SEASONS)}
    q = S[S["plays"] >= min_plays].assign(si=lambda d: d["season"].map(idx))
    return q.merge(q.assign(si=q["si"] - 1), on=["PLAYER_ID", "si"], suffixes=("1", "2"))


def luck_model(S: pd.DataFrame, half: int | None = None) -> dict:
    """rel = prior(n75) + real gap + noise, with Var(rel - prior) = tau2(n75) + phi / plays.

    prior: play-weighted quadratic in on-ball plays per 75, since low-usage players are less efficient
    on the ball on average.
    tau2(n75) = a + b * min(n75, TAU_CAP): real spread, wider among low-usage players. Fit on the product
    of the same player's gaps in consecutive seasons; luck does not repeat, so its expected value is the
    real variance.
    phi: noise of a single play, from the within-season spread left after tau2.
    half: fit only on pairs (and seasons) whose first season index has this parity, for a held-out check."""
    idx = {s: i for i, s in enumerate(SEASONS)}
    q = S[S["plays"] >= MIN_PLAYS].copy()
    prior = np.poly1d(np.polyfit(q["n75"], q["rel"], 2, w=np.sqrt(q["plays"])))
    q["g"] = q["rel"] - prior(q["n75"])
    P = q.assign(si=q["season"].map(idx))
    P = P.merge(P.assign(si=P["si"] - 1), on=["PLAYER_ID", "si"], suffixes=("1", "2"))
    if half is not None:
        P = P[P["si"] % 2 == half]
        q = q[q["season"].map(idx) % 2 == half]
    nbar = ((P["n751"] + P["n752"]) / 2).clip(upper=TAU_CAP)
    X = np.column_stack([np.ones(len(P)), nbar])
    a, b = np.linalg.lstsq(X, (P["g1"] * P["g2"]).to_numpy(), rcond=None)[0]

    def tau2(n):
        return np.maximum(a + b * np.minimum(np.asarray(n, float), TAU_CAP), 1e-5)

    y = (q["g"] ** 2 - tau2(q["n75"])).to_numpy()
    x = 1.0 / q["plays"].to_numpy()
    w = q["plays"].to_numpy()
    phi = float(np.sum(w * x * y) / np.sum(w * x * x))
    return {"prior": prior, "tau2": tau2, "tau_coefs": (float(a), float(b)), "phi": phi, "pairs": len(P)}


def keep_share(lm: dict, n75, plays):
    t = lm["tau2"](n75)
    return t / (t + lm["phi"] / np.clip(np.asarray(plays, float), 1e-9, None))


def kept_gap(S: pd.DataFrame, lm: dict) -> pd.Series:
    """The part of each player-season's gap from the average for his volume that we treat as real.

    His gap = average of his gaps this season and up to two earlier seasons with MIN_PLAYS+ on-ball plays,
    each weighted by its plays x LUCK_WEIGHTS. Share kept = tau2 / (tau2 + noise of that average), with
    noise = phi x sum(w^2 x plays) / (sum(w x plays))^2 and tau2 at this season's plays per 75. With one
    season this is keep_share."""
    idx = {s: i for i, s in enumerate(SEASONS)}
    si = S["season"].map(idx).to_numpy()
    g = (S["rel"] - lm["prior"](S["n75"].clip(upper=45))).to_numpy()
    plays = S["plays"].to_numpy(float)
    ok = plays >= MIN_PLAYS
    hist = pd.DataFrame({"g": g[ok], "plays": plays[ok]},
                        index=pd.MultiIndex.from_arrays([S["PLAYER_ID"].to_numpy()[ok], si[ok]]))
    w0 = LUCK_WEIGHTS[0]
    num, den, sq = w0 * plays * g, w0 * plays, w0 * w0 * plays
    for lag, w in enumerate(LUCK_WEIGHTS[1:], 1):
        key = pd.MultiIndex.from_arrays([S["PLAYER_ID"].to_numpy(), si - lag])
        h = hist.reindex(key)
        has = h["g"].notna().to_numpy()
        hp, hg = h["plays"].to_numpy(), h["g"].to_numpy()
        num[has] += w * hp[has] * hg[has]
        den[has] += w * hp[has]
        sq[has] += w * w * hp[has]
    den = np.clip(den, 1e-9, None)
    t = lm["tau2"](S["n75"])
    return pd.Series(t / (t + lm["phi"] * sq / den ** 2) * num / den, index=S.index)


def shrink(S: pd.DataFrame, lm: dict) -> pd.Series:
    return lm["prior"](S["n75"].clip(upper=45)) + kept_gap(S, lm)


def spread_by_volume(S: pd.DataFrame, lm: dict, bins=(0, 5, 8, 12, 18, 25, 60)) -> pd.DataFrame:
    """Real spread by on-ball plays per 75: covariance of the same player's gaps in consecutive seasons."""
    P = season_pairs(S)
    g1 = P["rel1"] - lm["prior"](P["n751"])
    g2 = P["rel2"] - lm["prior"](P["n752"])
    P = P.assign(g1=g1, g2=g2, b=pd.cut(P["n751"], list(bins)))
    rows = []
    for b, d in P.groupby("b", observed=True):
        c = np.cov(d["g1"], d["g2"])[0, 1]
        rows.append({"bin": f"{b.left:g}–{b.right:g}", "pairs": len(d), "measured": np.sqrt(max(c, 0)),
                     "model": float(np.sqrt(lm["tau2"](d[["n751", "n752"]].mean(axis=1)).mean()))})
    return pd.DataFrame(rows)


def persistence_check(S: pd.DataFrame, lm: dict, half: int | None = None) -> pd.DataFrame:
    """Top and bottom fifth by season-1 gap from the average for the player's volume: the part we keep vs the
    gap the next season, by season-1 plays. With half, check on the pairs the model was not fit on."""
    P = season_pairs(S.assign(kept=kept_gap(S, lm)))
    if half is not None:
        P = P[P["si"] % 2 != half]
    P = P.assign(g1=P["rel1"] - lm["prior"](P["n751"]), g2=P["rel2"] - lm["prior"](P["n752"]))
    rows = []
    for lo, hi in [(50, 300), (300, 800), (800, 1500), (1500, None)]:
        d = P[(P["plays1"] >= lo) & ((P["plays1"] < hi) if hi else True)]
        t, u = d[d["g1"] >= d["g1"].quantile(0.8)], d[d["g1"] <= d["g1"].quantile(0.2)]
        rows.append({"plays": f"{lo:,}–{hi:,}" if hi else f"{lo:,}+", "pairs": len(d),
                     "top_s1": t["g1"].mean(), "top_kept": t["kept1"].mean(), "top_s2": t["g2"].mean(),
                     "bot_s1": u["g1"].mean(), "bot_kept": u["kept1"].mean(), "bot_s2": u["g2"].mean()})
    return pd.DataFrame(rows)


def supply_curve(S: pd.DataFrame, col: str, grid: np.ndarray) -> np.ndarray:
    """Value (vs the on-ball average) of the play at share q of a team's on-ball load. Every player on the
    floor is an on-ball option, however many plays he uses, so player-seasons are laid out from least to
    most efficient, each weighted by its possessions (time on the court). A player above his share takes
    plays from his teammates' weakest options first. Returns value at each q."""
    q = S[S["plays"] >= MIN_PLAYS].sort_values(col)
    cum = (q["poss"].cumsum() - 0.5 * q["poss"]) / q["poss"].sum()
    return np.interp(grid, cum.to_numpy(), q[col].to_numpy())


# ── 2. Fraction due to the player ────────────────────────────────────────────

def pairs(S: pd.DataFrame) -> pd.DataFrame:
    c = pd.read_parquet(CACHE)[["PLAYER_ID", "season", "TEAM_ID", "traded", "has_pt", "age"]]
    c["PLAYER_ID"] = c["PLAYER_ID"].astype("int64")
    d = S.merge(c, on=["PLAYER_ID", "season"], how="inner")
    d["x"] = d["n75"] - d["E"]
    idx = {s: i for i, s in enumerate(SEASONS)}
    d["si"] = d["season"].map(idx)
    ok = d[(d["poss"] >= POSS_MIN) & ~d["traded"].astype(bool) & d["has_pt"].astype(bool)]
    P = ok.merge(ok.assign(si=ok["si"] - 1), on=["PLAYER_ID", "si"], suffixes=("1", "2"))
    P["group"] = np.where(P["TEAM_ID1"] == P["TEAM_ID2"], "stay", "move")
    return P


def cov_ratio(P: pd.DataFrame) -> float:
    s, m = P[P["group"] == "stay"], P[P["group"] == "move"]
    return np.cov(m["x1"], m["x2"])[0, 1] / np.cov(s["x1"], s["x2"])[0, 1]


def slope_ratio(P: pd.DataFrame) -> float:
    """Slope of x2 on x1 with an age term, movers / stayers."""
    out = {}
    for g in ("stay", "move"):
        d = P[P["group"] == g]
        X = np.column_stack([np.ones(len(d)), d["x1"], d["age1"] - 27, (d["age1"] - 27) ** 2])
        beta, *_ = np.linalg.lstsq(X, d["x2"], rcond=None)
        out[g] = beta[1]
    return out["move"] / out["stay"]


def boot(P: pd.DataFrame, fn, rng) -> tuple[float, float]:
    ids = P["PLAYER_ID"].unique()
    g = P.groupby("PLAYER_ID").indices
    vals = []
    for _ in range(N_BOOT):
        pick = rng.choice(ids, len(ids), replace=True)
        vals.append(fn(P.iloc[np.concatenate([g[i] for i in pick])]))
    return tuple(np.percentile(vals, [5, 95]))


# ── 3. Volume part of the baseline ───────────────────────────────────────────

def volume_part(n, E, f, T, vfun, steps: int = 200) -> np.ndarray:
    """PC per 75 from volume: integral from E' to n of (0 - v(k/T)) dk, with E' = E + (1 - f)(n - E).
    v is the displaced play's value vs the on-ball average (negative = below average)."""
    n = np.asarray(n, float)
    Ep = E + (1 - f) * (n - E)
    t = np.linspace(0, 1, steps)
    k = Ep[:, None] + (n - Ep)[:, None] * t[None, :]
    return -np.trapezoid(vfun(k / T), t, axis=1) * (n - Ep)


def centring(vol75, poss) -> float:
    """Amount per 75 possessions to add to every player so the volume part nets to zero across the league.
    The curve rises, so each extra play earns less credit than each missing play costs, and the raw total is
    negative even though extra and missing plays balance."""
    vol75, poss = np.asarray(vol75, float), np.asarray(poss, float)
    return -75 * np.sum(vol75 * poss / 75) / np.sum(poss)


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description="Step 9 analysis: displaced on-ball value and fraction due to the player.")
    ap.add_argument("--fraction", type=float, default=None, help="Override the fitted fraction in section 3")
    args = ap.parse_args()
    rng = np.random.default_rng(SEED)
    os.makedirs(FIG_DIR, exist_ok=True)

    S, info = load_all()
    lm = luck_model(S)
    S["rel_true"] = shrink(S, lm)
    spread = spread_by_volume(S, lm)
    check_all = persistence_check(S, lm)
    check_held = [persistence_check(S, luck_model(S, half=h), half=h) for h in (0, 1)]
    print(f"[INFO] Luck model: real spread {np.sqrt(lm['tau2'](3)):.3f} at 3 per 75, "
          f"{np.sqrt(lm['tau2'](TAU_CAP)):.3f} at {TAU_CAP}+; single-play noise {np.sqrt(lm['phi']):.2f}; "
          f"{lm['pairs']} season pairs")

    grid = np.linspace(0, 1, 201)
    v_meas = supply_curve(S, "rel", grid)
    v_true = supply_curve(S, "rel_true", grid)
    # Smooth: least-squares cubic in q on the luck-removed curve, used for the PC numbers
    coefs = np.polyfit(grid, v_true, 3)
    vfun = np.poly1d(coefs)

    P = pairs(S)
    f_cov = cov_ratio(P)
    f_slope = slope_ratio(P)
    ci_cov = boot(P, cov_ratio, rng)
    ci_slope = boot(P, slope_ratio, rng)
    big = P[(P["poss1"] >= 1500) & (P["poss2"] >= 1500)]
    f_big = slope_ratio(big)
    above, below = P[P["x1"] > 0], P[P["x1"] <= 0]
    f_above, f_below = slope_ratio(above), slope_ratio(below)
    print(f"[INFO] Fraction: covariance ratio {f_cov:.2f} ({ci_cov[0]:.2f}-{ci_cov[1]:.2f}), "
          f"slope ratio {f_slope:.2f} ({ci_slope[0]:.2f}-{ci_slope[1]:.2f}); {len(P)} pairs")
    f = args.fraction if args.fraction is not None else f_slope

    # ── Figures ──
    i = info.loc[REPORT_SEASON]
    fig, ax = plt.subplots(figsize=(9, 5))
    k = grid * i["T"]
    ax.plot(k, i["OB_NET_PPP"] + v_meas, color="#999999", lw=1.2, label="Measured (with luck)")
    ax.plot(k, i["OB_NET_PPP"] + v_true, color="#2a6fdb", lw=2, label="Luck removed")
    ax.plot(k, i["OB_NET_PPP"] + vfun(grid), color="#d9534f", lw=1, ls="--", label="Cubic fit")
    ax.axhline(i["OB_NET_PPP"], color="black", lw=0.8, ls=":", label=f"On-ball average {i['OB_NET_PPP']:.3f}")
    ax.axvline(i["E"], color="#555555", lw=0.8, ls=":")
    ax.set_xlabel(f"Team's k-th on-ball play per 75 possessions, least to most efficient ({REPORT_SEASON} scale)")
    ax.set_ylabel("Net points per play")
    ax.set_ylim(i["OB_NET_PPP"] - 0.5, i["OB_NET_PPP"] + 0.3)
    ax.legend(fontsize=8)
    ax.set_title("Value of the k-th on-ball play")
    plt.tight_layout()
    plt.savefig(os.path.join(FIG_DIR, "displaced_value.png"), dpi=150)
    plt.close()

    # ── Section 3 numbers for the report season ──
    r = S[S["season"] == REPORT_SEASON].copy()
    r["vol75"] = volume_part(r["n75"].to_numpy(), i["E"], f, i["T"], vfun)
    vfun_meas = np.poly1d(np.polyfit(grid, v_meas, 3))
    r["vol75_meas"] = volume_part(r["n75"].to_numpy(), i["E"], f, i["T"], vfun_meas)
    lg_net = 100 * np.sum(r["vol75"] * r["poss"] / 75) / (r["poss"].sum() / 5)     # per 100 team possessions
    c_vol = centring(r["vol75"], r["poss"])
    r["vol75"] += c_vol
    r["vol75_meas"] += centring(r["vol75_meas"], r["poss"])
    seasons_c = {s: centring(volume_part(d["n75"].to_numpy(), info.loc[s, "E"], f, info.loc[s, "T"], vfun), d["poss"])
                 for s, d in S.groupby("season")}
    # The pipeline's volume part today: the curve and share in scripts/calculate/config.py
    vfun_cfg = np.poly1d(OB_VOLUME_CURVE)
    r["vol75_cfg"] = volume_part(r["n75"].to_numpy(), i["E"], OB_VOLUME_SHARE, i["T"], vfun_cfg)
    r["vol75_cfg"] += centring(r["vol75_cfg"], r["poss"])
    csv = pd.read_csv(os.path.join(REPO_ROOT, "assets", "data", "season",
                                   f"league-table-{int(REPORT_SEASON[:4]) + 1}.csv"))
    TOT = "Total rPC/75"
    r = r.merge(csv[["Player", "Tm", TOT]], on="Player", how="left")
    q = r[(r["poss"] >= POSS_MIN) & r[TOT].notna()].copy()
    q["d"] = q["vol75"] - q["vol75_cfg"]
    q["total_new"] = q[TOT] + q["d"]
    rho = q["total_new"].rank().corr(q[TOT].rank())

    # ── Report ──
    L = []
    a = L.append
    a("# On-ball volume: displaced plays and the fraction due to the player")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/onball_volume_analysis.py`  ")
    a("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9")
    a("")
    a("On-ball plays are isolation, pick-and-roll ball handler, post-up and miscellaneous scoring plays plus "
      "half-court passing plays. Net value is points plus the turnover charge, per play, with actual (not padded) "
      f"passing points. Seasons {SEASONS[0]} to {SEASONS[-1]}.")
    a("")
    a("## Equal share")
    a("")
    a("On-ball plays per 75 possessions for each player on the court (the league's on-ball plays ÷ its player "
      "possessions × 75), and the on-ball average after the turnover charge.")
    a("")
    a("| Season | Equal share per 75 | Team per 75 | On-ball average |")
    a("|---|---|---|---|")
    for s, row in info.iterrows():
        a(f"| {s} | {row['E']:.2f} | {row['T']:.1f} | {row['OB_NET_PPP']:.3f} |")
    a("")

    a("## 1. Value of displaced plays")
    a("")
    ta, tb = lm["tau_coefs"]
    a("**Luck removal.** For player-seasons with at least "
      f"{MIN_PLAYS} on-ball plays, a player's gap from the on-ball average = the average for his volume + his real "
      "gap + luck. The average for his volume is a play-weighted quadratic in on-ball plays per 75, since low-usage "
      "players are less efficient on the ball. Luck does not repeat from season to season, so the covariance of the "
      "same player's gaps in consecutive seasons measures the real spread. The real spread is wider among "
      f"low-usage players; we fit its square as a straight line in on-ball plays per 75 up to {TAU_CAP}, flat above "
      f"({ta:.5f} {tb:+.6f} × plays per 75). The noise of a single play comes from the within-season spread "
      f"left over: {np.sqrt(lm['phi']):.2f} points.")
    a("")
    a("| On-ball plays per 75 | Pairs | Real spread, measured | Real spread, fitted line |")
    a("|---|---|---|---|")
    for _, x in spread.iterrows():
        a(f"| {x['bin']} | {x['pairs']} | {x['measured']:.3f} | {x['model']:.3f} |")
    a("")
    w1, w2 = LUCK_WEIGHTS[1], LUCK_WEIGHTS[2]
    a("We take his gap from the average for his volume over this season and up to two earlier seasons with at "
      f"least {MIN_PLAYS} on-ball plays, weighted by plays, with the season before counting {w1:g} as much and the "
      f"one before that {w2:g}. We keep a share of it: real spread² ÷ (real spread² + the noise of that average). "
      "For one season the noise is single-play noise² ÷ plays.")
    a("")
    n3 = sum(LUCK_WEIGHTS) ** 2 / sum(w * w for w in LUCK_WEIGHTS)   # three equal seasons count like this many
    a("| Plays per 75 | Plays per season | Share kept, one season | Share kept, three seasons like it |")
    a("|---|---|---|---|")
    for n, pl in [(3, 120), (6, 250), (i["E"], 500), (20, 1200), (30, 2200)]:
        a(f"| {n:.4g} | {pl:,} | {float(keep_share(lm, n, pl)):.0%} | {float(keep_share(lm, n, pl * n3)):.0%} |")
    a("")
    a("**Check.** For the same player in consecutive seasons, the top and bottom fifth by season-1 gap from the "
      "average for his volume: the part we keep against the gap the next season. On held-out pairs, the model is "
      "fit on pairs starting in even-numbered seasons and checked on the rest, and the other way round.")
    a("")
    for label, c in [("All pairs", check_all), ("Held out, fit on even", check_held[0]),
                     ("Held out, fit on odd", check_held[1])]:
        a(f"*{label}*")
        a("")
        a("| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | "
          "Bottom fifth: season-1 gap | Kept | Next season |")
        a("|---|---|---|---|---|---|---|---|")
        for _, x in c.iterrows():
            a(f"| {x['plays']} | {x['pairs']} | {x['top_s1']:+.3f} | {x['top_kept']:+.3f} | {x['top_s2']:+.3f} | "
              f"{x['bot_s1']:+.3f} | {x['bot_kept']:+.3f} | {x['bot_s2']:+.3f} |")
        a("")
    a("**Curve.** Every player on the floor is an on-ball option, however many plays he uses. We line up the "
      "league's player-seasons from the least to the most efficient (luck removed), each counted by its possessions, "
      "and scale the line to one team's on-ball load per 75 possessions. A player above his share takes plays from "
      "his teammates' weakest options first, so the value of the k-th play is the value of the player-season at "
      f"that point. In {REPORT_SEASON} units (team load {i['T']:.1f} per 75, "
      f"equal share {i['E']:.1f}):")
    a("")
    a("| k-th play per 75 | Share of team load | Measured | Luck removed | Cubic fit |")
    a("|---|---|---|---|---|")
    for kk in [0, 2.5, 5, 7.5, 10, round(i["E"], 2), 15, 20, 25, 30, 35, 40, 45, 50, 55]:
        qq = kk / i["T"]
        if qq > 1:
            continue
        a(f"| {kk:g} | {qq:.0%} | {i['OB_NET_PPP'] + np.interp(qq, grid, v_meas):.3f} | "
          f"{i['OB_NET_PPP'] + np.interp(qq, grid, v_true):.3f} | {i['OB_NET_PPP'] + vfun(qq):.3f} |")
    a("")
    cross = grid[np.argmax(v_true >= 0)] * i["T"]
    a(f"The luck-removed curve crosses the on-ball average at about play {cross:.0f} of {i['T']:.0f}. "
      "Cubic in q = k ÷ team load, value vs the on-ball average: "
      + " ".join(f"{c:+.4f}·q^{3 - j}" if j < 3 else f"{c:+.4f}" for j, c in enumerate(coefs)) + ".")
    a("")
    a("![Value of the k-th on-ball play](../scripts/analysis/onball_volume_figures/displaced_value.png)")
    a("")

    a("## 2. Fraction of on-ball volume due to the player")
    a("")
    a("Excess = on-ball plays per 75 − equal share. Pairs of consecutive seasons, "
      f"{POSS_MIN}+ possessions both seasons, no mid-season trade in either. Stayers keep both their own part "
      "and their team's part of the excess; movers keep only their own. Fraction = slope of season-2 excess on "
      "season-1 excess for movers ÷ the same slope for stayers, each with an age term (the regression idea of step 5, "
      "method 2). Volume is measured over hundreds of plays, so sampling noise barely dampens either slope. The "
      "covariance ratio (step 5, method 1) comes out lower because movers' season-1 excess is less spread out than "
      "stayers' (SD below); it assumes the two groups have the same spread.")
    a("")
    ns, nm = (P["group"] == "stay").sum(), (P["group"] == "move").sum()
    a("| Estimate | Fraction | 90% range |")
    a("|---|---|---|")
    a(f"| Covariance ratio ({ns} stayer and {nm} mover pairs) | {f_cov:.2f} | {ci_cov[0]:.2f}–{ci_cov[1]:.2f} |")
    a(f"| Slope ratio, with an age term | {f_slope:.2f} | {ci_slope[0]:.2f}–{ci_slope[1]:.2f} |")
    a(f"| Slope ratio, 1,500+ possessions both seasons ({len(big)} pairs) | {f_big:.2f} | — |")
    a(f"| Slope ratio, above the equal share in season 1 ({len(above)} pairs) | {f_above:.2f} | — |")
    a(f"| Slope ratio, at or below the equal share in season 1 ({len(below)} pairs) | {f_below:.2f} | — |")
    a("")
    for g in ("stay", "move"):
        d = P[P["group"] == g]
        a(f"- {'Stayers' if g == 'stay' else 'Movers'}: season-1 excess mean {d['x1'].mean():+.2f}, "
          f"SD {d['x1'].std():.2f}; season-2 mean {d['x2'].mean():+.2f}, SD {d['x2'].std():.2f}.")
    a("")
    a("Known bias, as in step 5: teams acquire players for what they do, so movers look somewhat more persistent "
      "and the fraction runs a little high.")
    a("")

    a(f"## 3. What it implies for PC ({REPORT_SEASON})")
    a("")
    a(f"Fraction {f:.2f}, equal share {i['E']:.2f} per 75, the cubic curve. Volume part per 75 = the gap between "
      "the on-ball average and the displaced plays' value, summed over the extra plays due to him (or the "
      "missing plays due to him, with the sign reversed).")
    a("")
    a("Extra and missing plays balance across the league, but the curve rises, so each extra play earns less "
      f"credit than each missing play costs. Before centring, the volume part totals {lg_net:+.2f} points per 100 "
      f"team possessions. We add the same amount per possession to every player so it nets to zero each season: "
      f"{c_vol:+.3f} per 75 in {REPORT_SEASON}, "
      f"{min(seasons_c.values()):+.3f} to {max(seasons_c.values()):+.3f} across {SEASONS[0]} to {SEASONS[-1]}. "
      "The volume part and measured-curve columns below are centred this way.")
    a("")
    a(f"Qualified players (Poss ≥ {POSS_MIN}), {len(q)}: volume part mean {q['vol75'].mean():+.2f}, SD "
      f"{q['vol75'].std():.2f} per 75. With the curve and share the pipeline uses now (`scripts/calculate/config.py`: "
      f"share {OB_VOLUME_SHARE:.2f}, curve " + ", ".join(f"{c:+.4f}" for c in OB_VOLUME_CURVE) + "), "
      f"SD {q['vol75_cfg'].std():.2f}. Change: mean size {q['d'].abs().mean():.3f} per 75, largest "
      f"{q['d'].abs().max():.3f}.")
    a("")
    a("The measured-curve column uses the curve with luck left in, on the same basis, to show what luck removal "
      "changes.")
    a("")
    a("| On-ball plays per 75 | Players | Volume part per 75 | Pipeline today | Measured curve, same basis |")
    a("|---|---|---|---|---|")
    q["bin"] = pd.cut(q["n75"], [0, 5, 10, 15, 20, 25, 30, 100], right=False)
    for b, g in q.groupby("bin", observed=True):
        a(f"| {int(b.left)}–{int(b.right) if b.right < 100 else '+'} | {len(g)} | {g['vol75'].mean():+.2f} | "
          f"{g['vol75_cfg'].mean():+.2f} | {g['vol75_meas'].mean():+.2f} |")
    a("")
    a("| Player | Tm | On-ball plays per 75 | Volume part per 75 | Pipeline today | Change |")
    a("|---|---|---|---|---|---|")
    show = pd.concat([q.nlargest(10, "n75"), q.nsmallest(5, "n75"), q.nlargest(5, "d"), q.nsmallest(5, "d")])
    show = show[~show.index.duplicated()].sort_values("n75", ascending=False)
    for _, x in show.iterrows():
        a(f"| {x['Player']} | {x['Tm']} | {x['n75']:.1f} | {x['vol75']:+.2f} | {x['vol75_cfg']:+.2f} | "
          f"{x['d']:+.2f} |")
    a("")

    a(f"**Total rPC/75** with the pipeline's volume part swapped for this one: SD {q[TOT].std():.2f} today, "
      f"{q['total_new'].std():.2f} after; rank correlation {rho:.4f}.")
    a("")
    top = q.nlargest(20, "total_new").copy()
    top["rank_old"] = q[TOT].rank(ascending=False).reindex(top.index).astype(int)
    a("| Rank | Player | Tm | On-ball plays per 75 | Total rPC/75 after | Today | Rank today |")
    a("|---|---|---|---|---|---|---|")
    for j, (_, x) in enumerate(top.iterrows(), 1):
        a(f"| {j} | {x['Player']} | {x['Tm']} | {x['n75']:.1f} | {x['total_new']:+.2f} | {x[TOT]:+.2f} | {x['rank_old']} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK] Wrote {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
