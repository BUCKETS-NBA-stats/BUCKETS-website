"""
scripts/analysis/onball_volume_steps.py

Step-by-step bridge from today's Floor raising PC to the on-ball volume part proposed in
docs/onball_volume_results.md (step 9 of docs/2026-12-03_baseline_refinement_plan.md). Each step
changes one thing, and we report the result for 2024-25 qualified players in PC per 75.

The engine is the same throughout. Lay player-seasons out from the least to the most valuable on-ball
option, scale the line to a team's on-ball load, and add up the gap below the baseline:
    F(N) = sum over the first N plays of (baseline - value of the play)
A player's volume part = F(his volume) - F(anchor).

Inputs:
  --fit-dir   season CSVs from commit 706ad99 (2026-04-14), the data today's Floor raising coefficients
              were fit on (default .tmp_explainer/apr_seasons; `git show 706ad99:assets/data/season/...`)
  assets/data/season/*.csv for the current values (judged against the on-ball average)
  onball_volume_analysis.season_frame for actual (unpadded) passing points and luck removal

Output: docs/onball_volume_steps.md
Analysis only. Does NOT modify the pipeline.
"""

import argparse
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
from scipy.integrate import cumulative_trapezoid

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)
sys.path.insert(0, os.path.dirname(__file__))

import onball_volume_analysis as A
from scripts.calculate import config as C

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "onball_volume_steps.md")
SEASON_DIR = os.path.join(REPO_ROOT, "assets", "data", "season")
YEARS = {s: str(int(s[:4]) + 1) for s in A.SEASONS}
REPORT = "2024-25"
POSS_MIN = 600
MIN_PLAYS = 50
FRACTION = 0.93
SHOW = ["Trae Young", "Shai Gilgeous-Alexander", "Jalen Brunson", "Nikola Jokić", "Stephen Curry",
        "Draymond Green", "Jarrett Allen", "Derrick Jones Jr."]
GRID = np.linspace(0, 1, 2001)


# ── Data ──────────────────────────────────────────────────────────────────────

def load_csvs(folder: str) -> pd.DataFrame:
    out = []
    for s, y in YEARS.items():
        d = pd.read_csv(os.path.join(folder, f"league-table-{y}.csv"))
        d = d[d["Has data? On-ball"].astype(str) == "True"].copy()
        d["season"] = s
        d["value"] = d["On-ball rORTG"] / 100          # per play, vs the baseline in force
        d["n_g"] = d["On-ball Plays/g"]
        d["n75"] = d["On-ball Plays/75"]
        d["plays"] = d["n_g"] * d["Games"]
        d["poss"] = d["Possessions"]
        out.append(d[["season", "Player", "Tm", "Games", "poss", "plays", "n_g", "n75", "value",
                      "Floor raising rPC/75", "On-ball rPC/75"]].dropna(subset=["value", "n_g", "n75"]))
    return pd.concat(out, ignore_index=True)


def team_load_per_game(D: pd.DataFrame) -> float:
    """Today's method: each team's on-ball plays per game, averaged over teams and seasons."""
    games = {s: 82 for s in A.SEASONS}
    games.update({"2019-20": 72.6, "2020-21": 72, "2025-26": D[D["season"] == "2025-26"]["Games"].max()})
    t = D.groupby(["season", "Tm"])["plays"].sum().reset_index()
    t["pg"] = t["plays"] / t["season"].map(games)
    return t.groupby("season")["pg"].mean().mean()


# ── Engine ────────────────────────────────────────────────────────────────────

def curve(D: pd.DataFrame, value: str, weight: str) -> np.ndarray:
    """Value of the option at share q of the team load (GRID), least valuable first."""
    d = D.sort_values(value)
    w = d[weight].to_numpy()
    cum = (np.cumsum(w) - 0.5 * w) / w.sum()
    return np.interp(GRID, cum, d[value].to_numpy())


def F_from(v: np.ndarray, load: float, quad_fit: bool = False, pool_vol=None):
    """F(N) = -integral of v over the first N plays, N in axis units (team load = load)."""
    N = GRID * load
    F = cumulative_trapezoid(-v, N, initial=0.0)
    if not quad_fit:
        return lambda x: np.interp(np.asarray(x, float), N, F), None
    # today's fit: quadratic weighted by where players' volumes sit, floored at 20% of the median
    h, e = np.histogram(pool_vol, bins=50, range=(0, 46))
    dens = np.interp(N, (e[:-1] + e[1:]) / 2, h.astype(float))
    w = np.maximum(dens, 0.2 * np.median(dens))
    m = N <= pool_vol.max() + 2
    c = np.polyfit(N[m], F[m], 2, w=w[m])
    return np.poly1d(c), c


def per75(pc_g, r):
    return pc_g * r["Games"] * 75 / r["poss"]


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description="Step-by-step bridge from Floor raising PC to the proposed on-ball volume part.")
    ap.add_argument("--fit-dir", default=os.path.join(REPO_ROOT, ".tmp_explainer", "apr_seasons"))
    args = ap.parse_args()

    old = load_csvs(args.fit_dir)
    cur = load_csvs(SEASON_DIR)
    print(f"[INFO] {len(old)} April and {len(cur)} current player-seasons with on-ball data")

    # Players: current 2024-25 qualified, volumes from the current CSV (the same in every step)
    R = cur[(cur["season"] == REPORT) & (cur["poss"] >= POSS_MIN)].copy().reset_index(drop=True)
    qual_mask = R["Floor raising rPC/75"].notna()       # today's anchor: players with an on-ball scoring row
    load_g = team_load_per_game(old)

    S = pd.read_parquet(os.path.join(REPO_ROOT, ".tmp_explainer", "onball_S.parquet")) \
        if os.path.exists(os.path.join(REPO_ROOT, ".tmp_explainer", "onball_S.parquet")) else A.load_all()[0]
    lm = A.luck_model(S)
    S["true"] = A.shrink(S, lm)
    S_all = S
    S = S[S["plays"] >= MIN_PLAYS]
    sr = S[S["season"] == REPORT]
    E = sr["E"].iloc[0]
    T = 5 * E

    steps = []   # (label, explanation, Series of rPC/75 per player in R)

    def add(label, text, vals):
        steps.append((label, text, pd.Series(np.asarray(vals, float), index=R.index)))

    add("0. Today", "Floor raising rPC/75 as shipped.", R["Floor raising rPC/75"])

    # 1. Refit today's method on the data it was fit on
    pool = old[old["poss"] >= POSS_MIN]
    Fq, coefs = F_from(curve(pool, "value", "n_g"), load_g, quad_fit=True, pool_vol=pool["n_g"])
    raw = Fq(R["n75"])
    add("1. Refit on the April data",
        f"Check: today's method on the data the coefficients came from (April 2026). Refit "
        f"{coefs[2]:.3f} + {coefs[1]:.3f}·N {coefs[0]:+.5f}·N², against the pipeline's {C.FR_INTERCEPT:.3f} + "
        f"{C.FR_LINEAR:.3f}·N {C.FR_QUADRATIC:+.5f}·N². As in the pipeline, the per-game formula is applied to "
        "per-75 volume and centred at the qualified average.",
        raw - raw[qual_mask].mean())

    # 2. Same method on today's values
    pool_c = cur[cur["poss"] >= POSS_MIN]
    Fq3, coefs3 = F_from(curve(pool_c, "value", "n_g"), load_g, quad_fit=True, pool_vol=pool_c["n_g"])
    raw = Fq3(R["n75"])
    add("2. Refit on today's values",
        f"Same method, refit on today's on-ball values, judged against the on-ball average: {coefs3[2]:.3f} + "
        f"{coefs3[1]:.3f}·N {coefs3[0]:+.5f}·N². In April the typical on-ball play sat below the baseline then in "
        "force, and a curve built against too high a baseline credits every extra play with the difference.",
        raw - raw[qual_mask].mean())

    # 3. Per-game formula on per-game volume, converted to per 75
    g = Fq3(R["n_g"])
    add("3. Per game, converted to per 75",
        "Apply the per-game formula to per-game volume, centre per game, then convert the result to per 75 "
        "(× games × 75 ÷ possessions).",
        per75(g - g[qual_mask].mean(), R))

    # 4. Exact curve instead of the quadratic fit
    F4, _ = F_from(curve(pool_c, "value", "n_g"), load_g)
    g = F4(R["n_g"])
    add("4. Exact curve", "Use the curve itself instead of a quadratic fitted to it.",
        per75(g - g[qual_mask].mean(), R))

    # 5. Per 75: volume per 75, team load per 75
    F5, _ = F_from(curve(pool_c, "value", "n_g"), T)
    x = F5(R["n75"])
    add("5. Per 75 possessions",
        f"Volume per 75 possessions, and a team's on-ball load per 75 ({T:.1f}) instead of per game "
        f"({load_g:.1f}). Options still weighted by plays per game.",
        x - x[qual_mask].mean())

    # 6. Count options by possessions
    F6, _ = F_from(curve(pool_c, "value", "poss"), T)
    x = F6(R["n75"])
    add("6. Options counted by possessions",
        "Each player-season counts by its time on the court, not its plays per game.",
        x - x[qual_mask].mean())

    # 7. All players with 50+ on-ball plays
    pool7 = cur[cur["plays"] >= MIN_PLAYS]
    F7, _ = F_from(curve(pool7, "value", "poss"), T)
    x = F7(R["n75"])
    add("7. All players", f"Include every player-season with {MIN_PLAYS}+ on-ball plays, not only {POSS_MIN}+ "
        "possessions.", x - x[qual_mask].mean())

    # 8. Anchor at the equal share
    x = F7(R["n75"]) - F7(E)
    add("8. From the equal share",
        f"Measure each player from the equal share ({E:.2f} per 75) instead of centring at the qualified average.", x)

    # 9. Fraction due to the player
    n = R["n75"].to_numpy()
    Ep = E + (1 - FRACTION) * (n - E)
    add("9. Fraction due to him", f"Only {FRACTION:.0%} of his extra or missing plays are due to him.",
        F7(n) - F7(Ep))

    # 10. Actual passing points (unpadded) and our own on-ball net value
    F10, _ = F_from(curve(S, "rel", "poss"), T)
    add("10. Actual passing points",
        "Rank by net value per on-ball play with actual passing points, not padded (the basis for luck removal).",
        F10(n) - F10(Ep))

    # 11. Luck removal
    F11, _ = F_from(curve(S, "true", "poss"), T)
    add("11. Luck removed", "Rank by value with luck removed.", F11(n) - F11(Ep))

    # 12. Centred so the league total is zero
    a_all = S_all[S_all["season"] == REPORT]
    na = a_all["n75"].to_numpy()
    Epa = E + (1 - FRACTION) * (na - E)
    c = A.centring(F11(na) - F11(Epa), a_all["poss"])
    add("12. Centred", f"Add {c:+.3f} per 75 to every player so the volume part nets to zero across the league "
        "(each extra play earns less than each missing play costs, since the curve rises). "
        "This is the proposed approach.", F11(n) - F11(Ep) + c)

    # ── Report ──
    L = []
    a = L.append
    a("# On-ball volume: from today's Floor raising PC to the proposed approach, step by step")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/onball_volume_steps.py`  ")
    a("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9; results in `docs/onball_volume_results.md`")
    a("")
    a("Every step uses the same idea. We line up player-seasons from the least to the most valuable on-ball option, "
      "scale the line to a team's on-ball load, and add up how far each play falls below the baseline. A player's "
      "volume part is that sum at his volume minus the sum at the anchor. Each step changes one thing. Players are "
      f"{REPORT} qualified players (Poss ≥ {POSS_MIN}); figures are PC per 75 possessions.")
    a("")
    a("## Steps")
    a("")
    for lab, txt, _ in steps:
        a(f"- **{lab}.** {txt}")
    a("")

    R["bin"] = pd.cut(R["n75"], [0, 5, 10, 15, 20, 25, 30, 100], right=False)
    bins = [b for b in R["bin"].cat.categories if (R["bin"] == b).any()]
    a("## Average by on-ball volume")
    a("")
    a("| Step | " + " | ".join(f"{int(b.left)}–{int(b.right) if b.right < 100 else '+'}" for b in bins)
      + " | SD |")
    a("|---|" + "---|" * (len(bins) + 1))
    a("| Players | " + " | ".join(str(int((R["bin"] == b).sum())) for b in bins) + " | |")
    for lab, _, v in steps:
        a(f"| {lab} | " + " | ".join(f"{v[R['bin'] == b].mean():+.2f}" for b in bins) + f" | {v.std():.2f} |")
    a("")

    a("## Players")
    a("")
    sel = R[R["Player"].isin(SHOW)].sort_values("n75", ascending=False)
    a("| Step | " + " | ".join(f"{p} ({n:.1f})" for p, n in zip(sel["Player"], sel["n75"])) + " |")
    a("|---|" + "---|" * len(sel))
    for lab, _, v in steps:
        a(f"| {lab} | " + " | ".join(f"{v[i]:+.2f}" for i in sel.index) + " |")
    a("")
    a("Numbers in brackets are on-ball plays per 75. Players with no on-ball scoring row have no Floor raising "
      "PC today, so step 0 is blank for them and steps 1–7 centre on the players who have one.")
    a("")

    a("## On-ball PC plus the volume part")
    a("")
    a("The volume part only makes sense together with the baseline for the player's own on-ball plays. In April, "
      "when the Floor raising coefficients were fit, on-ball plays were judged against a baseline above the "
      "on-ball average, and Floor raising gave most of that back. Since then the on-ball baseline has come down "
      "to the on-ball average, but the coefficients haven't been refit.")
    a("")
    apr = pd.read_csv(os.path.join(args.fit_dir, f"league-table-{YEARS[REPORT]}.csv"))
    apr = apr.set_index("Player")
    final = steps[-1][2]
    a("| Player | April: on-ball PC + Floor raising | Today: on-ball PC + Floor raising | Proposed: on-ball PC + volume part |")
    a("|---|---|---|---|")
    for i_, row in sel.iterrows():
        p = row["Player"]
        ob_now = R.loc[i_, "On-ball rPC/75"]
        if p in apr.index:
            ar = apr.loc[p]
            ap_s = f"{ar['On-ball rPC/75']:+.2f} {ar['Floor raising rPC/75']:+.2f} = {ar['On-ball rPC/75'] + ar['Floor raising rPC/75']:+.2f}"
        else:
            ap_s = "—"
        today = R.loc[i_, "Floor raising rPC/75"]
        a(f"| {p} | {ap_s} | {ob_now:+.2f} {today:+.2f} = {ob_now + today:+.2f} | "
          f"{ob_now:+.2f} {final[i_]:+.2f} = {ob_now + final[i_]:+.2f} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK] Wrote {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
