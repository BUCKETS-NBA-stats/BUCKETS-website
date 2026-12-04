"""
scripts/analysis/expected_volume_by_position.py

Step 3 of docs/2026-12-03_baseline_refinement_plan.md.

For each off-ball play type, putbacks and transition, fits the volume a player
is expected to get given their position index (Basketball-Reference lineup-based
position, 1.0 = pure PG to 5.0 = pure C).

Volume  = plays per 100 of the player's offensive possessions (pbp__OffPoss).
          Off-ball / putbacks: scoring plays (phase1a).
          Transition: scoring + playmaking plays (phase4 total_plays), the same
          quantity today's transition baseline is applied to.
Ratio   = volume / that season's league rate for the play type, so seasons with
          different play-type mixes (e.g. spot-up growth) pool cleanly.
Fit     = possession-weighted cubic polynomial of ratio on position index,
          pooled across seasons. Expected volume = fit(position) x league rate.

Also reports:
  - share of the variance in ratio explained by position (weighted R^2)
  - early (2013-14..2018-19) vs late (2019-20..) fits, to check pooling
  - team-style test: does the team's own rate for the play type explain the
    remaining variation (non-traded players only)?
  - players furthest above expected, for an eyeball check

Outputs:
  docs/expected_volume_results.md
  scripts/analysis/expected_volume_figures/*.png

Analysis only. Does NOT modify build_season.py, config.py or calculation_spec.md.
"""

import io
import os
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "expected_volume_results.md")
FIGURES_DIR = os.path.join(os.path.dirname(__file__), "expected_volume_figures")

SEASONS = [
    "2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20",
    "2020-21", "2021-22", "2022-23", "2023-24", "2024-25", "2025-26",
]
EARLY = set(SEASONS[:6])
POSS_MIN = 600
DEGREE = 3

PLAYTYPES = [  # (key, label)
    ("spotup", "Spot-Up"),
    ("offscreen", "Off-Screen"),
    ("handoff", "Handoff"),
    ("prrollman", "Roll and Pop"),
    ("cut", "Open Rim (cut)"),
    ("offrebound", "Putbacks"),
    ("transition", "Transition"),
]
LABEL = dict(PLAYTYPES)


# ── Data ──────────────────────────────────────────────────────────────────────

def season_panel(season: str) -> tuple[pd.DataFrame, dict]:
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    staging_path = os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet")
    ctg_path = os.path.join(raw, "ctg_league_averages.json")
    pct_path = os.path.join(raw, "pct_ast_pts_in_pa.json")
    pos_path = os.path.join(raw, "bbref_positions.parquet")
    trad_path = os.path.join(raw, "nba_traditional_totals.parquet")
    for p in (staging_path, ctg_path, pct_path, pos_path, trad_path):
        if not os.path.exists(p):
            raise FileNotFoundError(f"Missing REQUIRED file: {p}")

    import json
    df = pd.read_parquet(staging_path)
    cfg = build_config(ctg_path)
    with open(pct_path, encoding="utf-8") as f:
        cfg["PCT_AST_PTS_IN_PA"] = json.load(f)["values"]["PCT_AST_PTS_IN_PA"]
    df = bs.compute_scoring_share_of_tov(df)

    # Same phase order as build_season.main, up to phase 4.
    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr_agg = bs.phase2_transition(df, cfg)
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg)
    pt3b = bs.phase3b_passing(pt3a, agg3a, tr_agg["TR_PPP_RATIO"], cfg)
    pt4 = bs.phase4_transition(pt2, pt3b, tr_agg, cfg)

    base = df[["PLAYER_ID", "Player", "pbp__OffPoss", "nba_trad__GP"]].dropna(subset=["PLAYER_ID"])
    base = base.drop_duplicates("PLAYER_ID").rename(columns={"pbp__OffPoss": "poss"})
    for key, _ in PLAYTYPES:
        if key == "transition":
            v = pt4[["PLAYER_ID", "total_plays"]].rename(columns={"total_plays": key})
        else:
            v = pt1a[key][["PLAYER_ID", "scoring_plays"]].rename(columns={"scoring_plays": key})
        base = base.merge(v, on="PLAYER_ID", how="left")
    base[[k for k, _ in PLAYTYPES]] = base[[k for k, _ in PLAYTYPES]].fillna(0.0)

    pos = pd.read_parquet(pos_path)
    pos = pos[pos["is_total"] & pos["PLAYER_ID"].notna()][["PLAYER_ID", "position_index", "n_team_rows", "bbref_name"]]
    pos["PLAYER_ID"] = pos["PLAYER_ID"].astype("int64")
    base["PLAYER_ID"] = base["PLAYER_ID"].astype("int64")
    base = base.merge(pos, on="PLAYER_ID", how="left")

    trad = pd.read_parquet(trad_path, columns=["PLAYER_ID", "TEAM_ABBREVIATION"])
    base = base.merge(trad, on="PLAYER_ID", how="left")
    base["season"] = season

    # League rate per 100 possessions, all players
    rates = {k: 100 * base[k].sum() / base["poss"].sum() for k, _ in PLAYTYPES}
    meta = {"season": season, "max_gp": float(df["nba_trad__GP"].max()),
            "TR_AVG_PLAYS": tr_agg["TR_AVG_PLAYS"], **{f"rate_{k}": r for k, r in rates.items()}}
    for k, _ in PLAYTYPES:
        base[f"vol_{k}"] = 100 * base[k] / base["poss"]
        base[f"ratio_{k}"] = base[f"vol_{k}"] / rates[k]
    return base, meta


# ── Fitting ───────────────────────────────────────────────────────────────────

def wfit(x: np.ndarray, y: np.ndarray, w: np.ndarray, deg: int = DEGREE) -> np.poly1d:
    return np.poly1d(np.polyfit(x, y, deg, w=np.sqrt(w)))


def wr2(y: np.ndarray, yhat: np.ndarray, w: np.ndarray) -> float:
    ybar = np.average(y, weights=w)
    return 1 - np.sum(w * (y - yhat) ** 2) / np.sum(w * (y - ybar) ** 2)


def main() -> int:
    os.makedirs(FIGURES_DIR, exist_ok=True)
    panels, metas = [], []
    for s in SEASONS:
        p, m = season_panel(s)
        panels.append(p); metas.append(m)
        print(f"[OK]   {s}: {len(p)} players, max GP {m['max_gp']:.0f}, "
              f"position index missing for {int(p['position_index'].isna().sum())}")
    allp = pd.concat(panels, ignore_index=True)
    meta = pd.DataFrame(metas).set_index("season")

    q = allp[(allp["poss"] >= POSS_MIN) & allp["position_index"].notna()].copy()
    print(f"[INFO] Qualified player-seasons (Poss >= {POSS_MIN}): {len(q)}")

    # Team rate for the team-style test (non-traded players' teams; team totals use all players)
    single = allp[(allp["n_team_rows"].fillna(1) <= 1)]
    team_tot = single.groupby(["season", "TEAM_ABBREVIATION"])[[k for k, _ in PLAYTYPES] + ["poss"]].sum()

    fits, rows, curves = {}, [], {}
    grid = np.linspace(1, 5, 81)
    for key, label in PLAYTYPES:
        x = q["position_index"].to_numpy()
        y = q[f"ratio_{key}"].to_numpy()
        w = q["poss"].to_numpy()
        f = wfit(x, y, w)
        fits[key] = f
        r2 = wr2(y, f(x), w)
        e = q["season"].isin(EARLY).to_numpy()
        fe, fl = wfit(x[e], y[e], w[e]), wfit(x[~e], y[~e], w[~e])
        early_late_gap = float(np.max(np.abs(fe(grid) - fl(grid))))

        # Team-style test: regress residual ratio (y / f(x)) on team's own relative rate (leave-one-out)
        qs = q[q["n_team_rows"].fillna(1) <= 1].copy()
        qs = qs.join(team_tot[[key, "poss"]].rename(columns={key: "t_plays", "poss": "t_poss"}),
                     on=["season", "TEAM_ABBREVIATION"])
        loo = 100 * (qs["t_plays"] - qs[key]) / (qs["t_poss"] - qs["poss"])
        qs["team_rel"] = loo / qs["season"].map(meta[f"rate_{key}"])
        qs = qs.replace([np.inf, -np.inf], np.nan).dropna(subset=["team_rel"])
        yt = qs[f"ratio_{key}"].to_numpy(); xt = qs["position_index"].to_numpy(); wt = qs["poss"].to_numpy()
        base_pred = f(xt)
        r2_pos = wr2(yt, base_pred, wt)
        # multiplicative team term: ratio ~ f(pos) * (a + b * team_rel)
        A = np.column_stack([base_pred, base_pred * qs["team_rel"].to_numpy()])
        coef, *_ = np.linalg.lstsq(A * np.sqrt(wt)[:, None], yt * np.sqrt(wt), rcond=None)
        r2_team = wr2(yt, A @ coef, wt)

        rows.append({
            "key": key, "label": label, "r2": r2, "early_late_gap": early_late_gap,
            "r2_pos_single": r2_pos, "r2_pos_team": r2_team, "team_coef": coef[1],
            "peak_pos": float(grid[np.argmax(f(grid))]), "min_pos": float(grid[np.argmin(f(grid))]),
            "ratio_at": {p: float(f(p)) for p in (1, 2, 3, 4, 5)},
            "coefs": f.coeffs.tolist(),
        })
        curves[key] = (fe, fl)
        q[f"exp_{key}"] = f(q["position_index"]) * q["season"].map(meta[f"rate_{key}"])
        q[f"excess_{key}"] = q[f"vol_{key}"] - q[f"exp_{key}"]
        print(f"[OK]   {label:16s} R2={r2:.2f}  early/late max gap={early_late_gap:.2f}  "
              f"team term: R2 {r2_pos:.2f} -> {r2_team:.2f}")

    # ── Figures ───────────────────────────────────────────────────────────────
    fig, axes = plt.subplots(2, 4, figsize=(18, 8))
    for ax, (key, label) in zip(axes.flat, PLAYTYPES):
        ax.scatter(q["position_index"], q[f"ratio_{key}"], s=4, alpha=0.15, color="#4C78A8")
        b = pd.cut(q["position_index"], np.arange(1, 5.01, 0.25), include_lowest=True)
        bm = q.groupby(b, observed=True).apply(
            lambda g: np.average(g[f"ratio_{key}"], weights=g["poss"]), include_groups=False)
        ax.plot([iv.mid for iv in bm.index], bm.values, "o", color="#222", ms=4, label="binned mean")
        ax.plot(grid, fits[key](grid), color="#E45756", lw=2, label="cubic fit (all)")
        fe, fl = curves[key]
        ax.plot(grid, fe(grid), color="#F58518", lw=1, ls="--", label="2013-14 to 2018-19")
        ax.plot(grid, fl(grid), color="#54A24B", lw=1, ls="--", label="2019-20 to 2025-26")
        ax.set_title(label); ax.set_xlabel("position index (1 = PG, 5 = C)"); ax.set_ylabel("volume / league rate")
        ax.set_ylim(0, max(3.0, float(np.nanpercentile(q[f"ratio_{key}"], 99))))
    axes.flat[-1].axis("off")
    axes.flat[0].legend(fontsize=7)
    fig.tight_layout()
    fig_path = os.path.join(FIGURES_DIR, "expected_volume_by_position.png")
    fig.savefig(fig_path, dpi=110)
    plt.close(fig)

    # ── Results doc ───────────────────────────────────────────────────────────
    L = []
    a = L.append
    a("# Expected volume by position — results")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/expected_volume_by_position.py`  ")
    a("**Plan step:** 3 of `docs/2026-12-03_baseline_refinement_plan.md`  ")
    a(f"**Data:** {len(q)} player-seasons with Poss ≥ {POSS_MIN}, 2013-14 to 2025-26, regular season. "
      "Position index from Basketball-Reference (`bbref_positions.parquet`, combined row for traded players).")
    a("")
    a("**Volume** = plays per 100 of the player's offensive possessions. Off-ball and putbacks use scoring plays; "
      "transition uses scoring + playmaking plays (`total_plays`), the quantity today's transition baseline applies to. "
      "**Ratio** = volume ÷ that season's league rate, so 1.0 = league-average volume. "
      "**Expected volume** = fitted ratio at the player's position index × season league rate.")
    a("")
    a("![Expected volume by position](../scripts/analysis/expected_volume_figures/expected_volume_by_position.png)")
    a("")
    a("## Fitted ratio by position")
    a("")
    a("| Play type | 1.0 (PG) | 2.0 | 3.0 | 4.0 | 5.0 (C) | Peak at | R² (position alone) | Early vs late: max gap |")
    a("|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        ra = r["ratio_at"]
        a(f"| {r['label']} | {ra[1]:.2f} | {ra[2]:.2f} | {ra[3]:.2f} | {ra[4]:.2f} | {ra[5]:.2f} | "
          f"{r['peak_pos']:.2f} | {r['r2']:.2f} | {r['early_late_gap']:.2f} |")
    a("")
    a("R² is the share of the (possession-weighted) variation in volume ratio explained by position alone. "
      "Early vs late gap is the largest difference, anywhere from 1 to 5, between curves fitted on 2013-14 to 2018-19 and on 2019-20 onward; "
      "small gaps mean pooling with the season scaling is fine.")
    a("")
    a("## Team-style test")
    a("")
    a("Does the player's team's own rate for the play type (leave-one-out, relative to league) explain the variation position doesn't? "
      "Non-traded players only. Model: ratio = fit(position) × (a + b × team rate).")
    a("")
    a("| Play type | R² position only | R² position + team | Team coefficient b |")
    a("|---|---|---|---|")
    for r in rows:
        a(f"| {r['label']} | {r['r2_pos_single']:.2f} | {r['r2_pos_team']:.2f} | {r['team_coef']:.2f} |")
    a("")
    a("## Players furthest above expected (plays per 100 possessions)")
    a("")
    for key, label in PLAYTYPES:
        top = q.nlargest(10, f"excess_{key}")
        a(f"**{label}** (league rate 2024-25: {meta.loc['2024-25', f'rate_{key}']:.2f} per 100)")
        a("")
        a("| Player | Season | Pos. index | Actual | Expected | Excess |")
        a("|---|---|---|---|---|---|")
        for t in top.itertuples():
            a(f"| {t.Player} | {t.season} | {t.position_index:.2f} | {getattr(t, 'vol_' + key):.2f} | "
              f"{getattr(t, 'exp_' + key):.2f} | {getattr(t, 'excess_' + key):+.2f} |")
        a("")
    a("## League rates by season (plays per 100 possessions)")
    a("")
    a("| Season | Max GP | " + " | ".join(l for _, l in PLAYTYPES) + " | TR_AVG_PLAYS (today's threshold) |")
    a("|---|---|" + "---|" * (len(PLAYTYPES) + 1))
    for s, m in meta.iterrows():
        a(f"| {s} | {m['max_gp']:.0f} | " + " | ".join(f"{m['rate_' + k]:.2f}" for k, _ in PLAYTYPES)
          + f" | {m['TR_AVG_PLAYS']:.2f} |")
    a("")
    a("Note on today's transition rule: `TR_AVG_PLAYS` is an unweighted mean of transition *scoring* plays per 100, "
      "but it is compared with *scoring + playmaking* plays per 100 (`transition_poss_per_100`). "
      "The threshold is therefore lower than a like-for-like league average, so more of each player's transition volume "
      "is judged against half court than intended. The new method replaces this rule.")
    a("")
    a("## Fit coefficients (ratio = c3·x³ + c2·x² + c1·x + c0, x = position index)")
    a("")
    a("| Play type | c3 | c2 | c1 | c0 |")
    a("|---|---|---|---|---|")
    for r in rows:
        c = r["coefs"]
        a(f"| {r['label']} | {c[0]:.6f} | {c[1]:.6f} | {c[2]:.6f} | {c[3]:.6f} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC.replace(chr(92), '/')}")
    print(f"[OK]   Figure:  {fig_path.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
