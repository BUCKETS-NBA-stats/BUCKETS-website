"""
scripts/analysis/update_floor_raising_regression.py

Re-derives the floor raising quadratic regression coefficients from all
available season CSVs (2013-14 through 2025-26).

Outputs:
  docs/floor_raising_regression_results.md
  scripts/analysis/floor_raising_figures/*.png

Do NOT modify build_season.py or calculation_spec.md — this is analysis only.
"""

import os
import sys
import io
import datetime

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
import scipy.integrate
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# ── Paths ─────────────────────────────────────────────────────────────────────
REPO_ROOT   = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SEASON_DIR  = os.path.join(REPO_ROOT, "assets", "data", "season")
FIGURES_DIR = os.path.join(os.path.dirname(__file__), "floor_raising_figures")
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "floor_raising_regression_results.md")

os.makedirs(FIGURES_DIR, exist_ok=True)

SEASONS = [
    ("2013-14", "2014"), ("2014-15", "2015"), ("2015-16", "2016"),
    ("2016-17", "2017"), ("2017-18", "2018"), ("2018-19", "2019"),
    ("2019-20", "2020"), ("2020-21", "2021"), ("2021-22", "2022"),
    ("2022-23", "2023"), ("2023-24", "2024"), ("2024-25", "2025"),
    ("2025-26", "2026"),
]

# Current coefficients (for comparison)
OLD_INTERCEPT = 0.308596
OLD_LINEAR    = 0.116029
OLD_QUADRATIC = -0.00142

POSS_MIN         = 600
WEIGHT_FLOOR_PCT = 0.20   # high-volume points get at least this fraction of median weight

# ── Team games per season (hardcoded) ─────────────────────────────────────────
# 82 for standard seasons, 72 for 2020-21 (COVID condensed schedule).
# 2019-20 per-team (bubble season — each team has different W+L totals).
# 2025-26 is in-progress: falls back to max(Games) per team at runtime.
SEASON_TEAM_GAMES = {
    "2013-14": 82, "2014-15": 82, "2015-16": 82, "2016-17": 82,
    "2017-18": 82, "2018-19": 82,
    "2020-21": 72,
    "2021-22": 82, "2022-23": 82, "2023-24": 82, "2024-25": 82,
}

SEASON_2020_TEAM_GAMES = {
    "MIL": 73, "TOR": 72, "LAL": 71, "LAC": 72, "BOS": 72,
    "DEN": 73, "IND": 73, "HOU": 72, "UTA": 72, "OKC": 72,
    "MIA": 73, "PHI": 73, "DAL": 75, "BKN": 72, "POR": 74,
    "PHX": 73, "MEM": 73, "ORL": 73, "SAS": 71, "SAC": 72,
    "NOP": 72, "CHA": 65, "WAS": 72, "CHI": 65, "NYK": 66,
    "DET": 66, "ATL": 67, "MIN": 64, "CLE": 65, "GSW": 65,
}


# ── Helpers ───────────────────────────────────────────────────────────────────
def load_season(yr: str) -> pd.DataFrame:
    path = os.path.join(SEASON_DIR, f"league-table-{yr}.csv")
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)

def to_f(series):
    return pd.to_numeric(series, errors="coerce")


# ── Step 1: Load and pool all player-seasons ──────────────────────────────────
print("=" * 72)
print("Step 1: Loading player-season data")
print("=" * 72)

all_onball_frames = []

for season, yr in SEASONS:
    df = load_season(yr)
    has_ob = df["Has data? On-ball"] == "True"
    sub = df[has_ob].copy()
    sub["season"]          = season
    sub["on_ball_plays_g"] = to_f(sub["On-ball Plays/g"])
    sub["on_ball_rortg"]   = to_f(sub["On-ball rORTG"])
    sub["possessions"]     = to_f(sub["Possessions"])
    sub["games"]           = to_f(sub["Games"])
    sub = sub.dropna(subset=["on_ball_plays_g", "on_ball_rortg", "games"])
    all_onball_frames.append(sub[[
        "Player", "Tm", "season", "on_ball_plays_g", "on_ball_rortg",
        "possessions", "games",
    ]])
    n_all = len(sub)
    n_600 = (sub["possessions"] >= POSS_MIN).sum()
    print(f"  {season}: {n_all:>4} with on-ball data, {n_600:>4} with Poss >= {POSS_MIN}")

all_onball = pd.concat(all_onball_frames, ignore_index=True)
pooled     = all_onball[all_onball["possessions"] >= POSS_MIN].copy()

print(f"\n  Total: {len(all_onball)} player-seasons with on-ball data")
print(f"         {len(pooled)} player-seasons with Poss >= {POSS_MIN} (regression pool)")


# ── Step 2: Average team on-ball plays per game ────────────────────────────────
# Divisor is fully hardcoded:
#   - 82 for standard seasons
#   - 72 for 2020-21 (COVID condensed schedule)
#   - Per-team values for 2019-20 (bubble season — each team played different # of games)
#   - max(Games) per team only for the current in-progress season (2025-26)
print("\n" + "=" * 72)
print("Step 2: Average team on-ball plays per game (hardcoded team games)")
print("=" * 72)

season_avgs      = {}
season_team_games_avg = {}   # for reporting (avg team games per season)

for season, yr in SEASONS:
    sdf = all_onball[all_onball["season"] == season]
    team_totals = sdf.groupby("Tm").apply(
        lambda t: (t["on_ball_plays_g"] * t["games"]).sum()
    )

    if season == "2019-20":
        team_games_s = pd.Series(SEASON_2020_TEAM_GAMES)
        # Only keep teams present in data
        team_games_s = team_games_s[team_games_s.index.isin(team_totals.index)]
    elif season in SEASON_TEAM_GAMES:
        n_games = SEASON_TEAM_GAMES[season]
        team_games_s = pd.Series(n_games, index=team_totals.index)
    else:
        # In-progress season (2025-26): fall back to max(Games) per team
        team_games_s = sdf.groupby("Tm")["games"].max()

    team_plays_pg = team_totals / team_games_s
    season_avg = team_plays_pg.mean()
    season_avgs[season] = season_avg
    season_team_games_avg[season] = team_games_s.mean()

TEAM_OB_PLAYS_PG = np.mean(list(season_avgs.values()))

print(f"\n  {'Season':<10}  {'Avg Team OB Plays/g':>20}  {'Avg Team Games':>14}")
print(f"  {'-'*48}")
for season, _ in SEASONS:
    print(f"  {season:<10}  {season_avgs[season]:>20.2f}  {season_team_games_avg[season]:>14.1f}")
print(f"  {'-'*48}")
print(f"  {'Grand mean':<10}  {TEAM_OB_PLAYS_PG:>20.2f}")

# Save bar chart
fig, ax = plt.subplots(figsize=(10, 4))
s_labels = [s for s, _ in SEASONS]
vals     = [season_avgs[s] for s in s_labels]
ax.bar(s_labels, vals, color="steelblue")
ax.axhline(TEAM_OB_PLAYS_PG, color="red", linestyle="--",
           label=f"Grand mean = {TEAM_OB_PLAYS_PG:.2f}")
ax.set_xlabel("Season")
ax.set_ylabel("Avg Team On-Ball Plays/g")
ax.set_title("Average Team On-Ball Plays per Game by Season\n(hardcoded team games divisor)")
ax.legend()
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.savefig(os.path.join(FIGURES_DIR, "team_ob_plays_by_season.png"), dpi=150)
plt.close()
print(f"\n  Saved: team_ob_plays_by_season.png")


# ── Step 3: Build weighted rORTG distribution ─────────────────────────────────
print("\n" + "=" * 72)
print("Step 3: Build weighted rORTG distribution")
print("=" * 72)

pooled_sorted = pooled.sort_values("on_ball_rortg").copy()
pooled_sorted["cumulative_plays"] = pooled_sorted["on_ball_plays_g"].cumsum()
total_supply = pooled_sorted["on_ball_plays_g"].sum()
pooled_sorted["team_play_number"] = (
    pooled_sorted["cumulative_plays"] / total_supply * TEAM_OB_PLAYS_PG
)

print(f"\n  rORTG distribution (pooled, Poss >= {POSS_MIN}):")
print(f"    min rORTG:    {pooled_sorted['on_ball_rortg'].min():.2f}")
print(f"    p25 rORTG:    {pooled_sorted['on_ball_rortg'].quantile(0.25):.2f}")
print(f"    median rORTG: {pooled_sorted['on_ball_rortg'].median():.2f}")
print(f"    p75 rORTG:    {pooled_sorted['on_ball_rortg'].quantile(0.75):.2f}")
print(f"    max rORTG:    {pooled_sorted['on_ball_rortg'].max():.2f}")
print(f"    team play # range: 0 – {pooled_sorted['team_play_number'].max():.2f}")

# Figure 4
fig, ax = plt.subplots(figsize=(10, 5))
ax.scatter(pooled_sorted["team_play_number"], pooled_sorted["on_ball_rortg"],
           s=2, alpha=0.3, color="steelblue")
ax.axhline(0, color="black", linewidth=0.8, linestyle="--")
ax.set_xlabel("Team Play Number (worst → best, plays/g)")
ax.set_ylabel("On-ball rORTG")
ax.set_title("Figure 4: Marginal rORTG vs Team Play Number\n(all player-seasons, Poss ≥ 600)")
plt.tight_layout()
plt.savefig(os.path.join(FIGURES_DIR, "figure4_marginal_rortg.png"), dpi=150)
plt.close()
print(f"\n  Saved: figure4_marginal_rortg.png")


# ── Step 4: Cumulative floor raising curve ────────────────────────────────────
print("\n" + "=" * 72)
print("Step 4: Compute cumulative floor raising curve")
print("=" * 72)

N_MAX    = 46.0
N_STEP   = 0.1
N_values = np.arange(0, N_MAX + N_STEP, N_STEP)

marginal_rortg = np.interp(
    N_values,
    pooled_sorted["team_play_number"].values,
    pooled_sorted["on_ball_rortg"].values,
)

cumulative_fr = scipy.integrate.cumulative_trapezoid(
    -marginal_rortg / 100, N_values, initial=0
)

print(f"\n  Cumulative floor raising at selected volumes:")
for n_check in [5, 10, 15, 20, 25, 30, 35, 40]:
    idx = int(round(n_check / N_STEP))
    print(f"    N={n_check:>2} plays/g:  {cumulative_fr[idx]:.4f} rPC/g")


# ── Step 5: Fit quadratic regression ─────────────────────────────────────────
print("\n" + "=" * 72)
print("Step 5: Fit quadratic regression (density weights with floor)")
print("=" * 72)

max_volume = pooled["on_ball_plays_g"].max()
fit_mask   = N_values <= (max_volume + 2)

# Density weights with floor so high-volume players aren't ignored
hist_counts, hist_edges = np.histogram(
    pooled["on_ball_plays_g"].dropna(), bins=50, range=(0, N_MAX)
)
hist_centers    = (hist_edges[:-1] + hist_edges[1:]) / 2
density_weights = np.interp(N_values, hist_centers, hist_counts.astype(float))
weight_floor    = np.median(density_weights) * WEIGHT_FLOOR_PCT
weights         = np.maximum(density_weights, weight_floor)

coeffs        = np.polyfit(N_values[fit_mask], cumulative_fr[fit_mask],
                            deg=2, w=weights[fit_mask])
NEW_QUADRATIC = coeffs[0]
NEW_LINEAR    = coeffs[1]
NEW_INTERCEPT = coeffs[2]

fitted_fr = np.polyval(coeffs, N_values)

print(f"\n  Max observed player volume: {max_volume:.1f} plays/g")
print(f"  Fit range: 0 – {max_volume + 2:.1f} plays/g")
print(f"  Weight floor: {WEIGHT_FLOOR_PCT:.0%} of median density weight")
print()
print(f"  {'Coefficient':<16}  {'Old':>12}  {'New':>12}  {'Change':>12}")
print(f"  {'-'*56}")
print(f"  {'FR_INTERCEPT':<16}  {OLD_INTERCEPT:>12.6f}  {NEW_INTERCEPT:>12.6f}  {NEW_INTERCEPT-OLD_INTERCEPT:>+12.6f}")
print(f"  {'FR_LINEAR':<16}  {OLD_LINEAR:>12.6f}  {NEW_LINEAR:>12.6f}  {NEW_LINEAR-OLD_LINEAR:>+12.6f}")
print(f"  {'FR_QUADRATIC':<16}  {OLD_QUADRATIC:>12.6f}  {NEW_QUADRATIC:>12.6f}  {NEW_QUADRATIC-OLD_QUADRATIC:>+12.6f}")


# ── Step 6: Validate ──────────────────────────────────────────────────────────
print("\n" + "=" * 72)
print("Step 6: Validation")
print("=" * 72)

# --- 6a. Segmented RMSE ---
p05 = pooled["on_ball_plays_g"].quantile(0.05)
p95 = pooled["on_ball_plays_g"].quantile(0.95)

def rmse_in_range(lo, hi):
    m = (N_values >= lo) & (N_values <= hi)
    return np.sqrt(np.mean((cumulative_fr[m] - fitted_fr[m])**2)) if m.sum() > 0 else float("nan")

rmse_full      = rmse_in_range(0, max_volume)
rmse_dense     = rmse_in_range(1, 20)
rmse_high      = rmse_in_range(25, max_volume)

print(f"\n  Segmented fit RMSE:")
print(f"    Dense range     (1–20 plays/g):           {rmse_dense:.6f} rPC/g")
print(f"    High-volume     (25–{max_volume:.0f} plays/g):      {rmse_high:.6f} rPC/g")
print(f"    Full range      (0–{max_volume:.0f} plays/g):      {rmse_full:.6f} rPC/g")

# --- Figure 5 with annotations ---
# Find Luka and Jokic volumes in 2025-26
df26_check  = load_season("2026")
has_ob26_c  = df26_check["Has data? On-ball"] == "True"
dff26_check = df26_check[has_ob26_c].copy()
dff26_check["_ob"] = to_f(dff26_check["On-ball Plays/g"])
elite_players = ["Luka Doncic", "Luka Dončić", "Nikola Jokic", "Nikola Jokić",
                 "James Harden", "Shai Gilgeous-Alexander"]
elite_vols = {}
for _, r in dff26_check.iterrows():
    for ep in elite_players:
        if r["Player"].lower().replace("č","c").replace("ć","c") == ep.lower().replace("č","c").replace("ć","c"):
            elite_vols[ep.split()[0] + " " + ep.split()[-1]] = float(r["_ob"])

fig, ax = plt.subplots(figsize=(10, 5))
ax.plot(N_values, cumulative_fr, color="steelblue", linewidth=2, label="Computed curve")
ax.plot(N_values, fitted_fr, color="red", linewidth=1.5, linestyle="--",
        label=f"Quadratic fit  a={NEW_INTERCEPT:.4f}  b={NEW_LINEAR:.4f}  c={NEW_QUADRATIC:.4f}")
ax.axvspan(p05, p95, alpha=0.07, color="green",
           label=f"5th–95th pct player range ({p05:.1f}–{p95:.1f})")
# Annotate elite player volumes
for name, vol in elite_vols.items():
    fr_at_vol = np.interp(vol, N_values, cumulative_fr)
    ax.axvline(vol, color="gray", linewidth=0.7, linestyle=":")
    ax.annotate(name, xy=(vol, fr_at_vol), xytext=(vol + 0.3, fr_at_vol - 0.15),
                fontsize=7, color="gray")
ax.set_xlabel("On-ball Plays/g")
ax.set_ylabel("Cumulative Floor Raising (rPC/g)")
ax.set_title("Figure 5: Cumulative Floor Raising Curve with Quadratic Fit")
ax.legend(fontsize=8)
plt.tight_layout()
plt.savefig(os.path.join(FIGURES_DIR, "figure5_cumulative_floor_raising.png"), dpi=150)
plt.close()
print(f"\n  Annotated elite player volumes in Figure 5:")
for name, vol in elite_vols.items():
    print(f"    {name}: {vol:.1f} plays/g")
print(f"  Saved: figure5_cumulative_floor_raising.png")

# --- 6b. Impact on 2025-26 player rankings ---
print("\n  Impact on 2025-26 player rankings:")
df26     = load_season("2026")
has_ob26 = df26["Has data? On-ball"] == "True"
dff26    = df26[has_ob26].copy()
ob_plays = to_f(dff26["On-ball Plays/g"])
poss26   = to_f(dff26["Possessions"])

def raw_fr(plays, intercept, linear, quadratic):
    return intercept + linear * plays + quadratic * plays**2

old_raw = raw_fr(ob_plays, OLD_INTERCEPT, OLD_LINEAR, OLD_QUADRATIC)
new_raw = raw_fr(ob_plays, NEW_INTERCEPT, NEW_LINEAR, NEW_QUADRATIC)

mask600      = poss26 >= POSS_MIN
old_baseline = old_raw[mask600].mean()
new_baseline = new_raw[mask600].mean()
old_fr       = old_raw - old_baseline
new_fr       = new_raw - new_baseline

corr = old_fr.corr(new_fr)
print(f"    Correlation (old vs new FR rPC/g): {corr:.6f}")
print(f"    Old baseline: {old_baseline:.6f}  New baseline: {new_baseline:.6f}")
print(f"    Mean |change|: {(new_fr - old_fr).abs().mean():.4f} rPC/g")
print(f"    Max change:    {(new_fr - old_fr).max():+.4f} rPC/g")
print(f"    Min change:    {(new_fr - old_fr).min():+.4f} rPC/g")

dff26         = dff26.copy()
dff26["old_fr"] = old_fr.values
dff26["new_fr"] = new_fr.values
dff26["delta"]  = (new_fr - old_fr).values
top20_old = dff26[mask600.values].nlargest(20, "old_fr")[
    ["Player", "On-ball Plays/g", "old_fr", "new_fr", "delta"]
]

print(f"\n  Top 20 by old Floor Raising rPC/g (2025-26, Poss >= 600):")
print(f"  {'Player':<26}  {'OB Plays/g':>10}  {'Old FR':>8}  {'New FR':>8}  {'Delta':>8}")
print(f"  {'-'*66}")
for _, r in top20_old.iterrows():
    print(f"  {r['Player']:<26}  {float(r['On-ball Plays/g']):>10.2f}  "
          f"{float(r['old_fr']):>8.4f}  {float(r['new_fr']):>8.4f}  {float(r['delta']):>+8.4f}")

# Player impact scatter
fig, ax = plt.subplots(figsize=(7, 7))
ax.scatter(old_fr, new_fr, s=6, alpha=0.5, color="steelblue")
lim = max(old_fr.abs().max(), new_fr.abs().max()) + 0.1
ax.plot([-lim, lim], [-lim, lim], "k--", linewidth=0.8, label="y = x")
ax.set_xlabel("Old Floor Raising rPC/g")
ax.set_ylabel("New Floor Raising rPC/g")
ax.set_title(f"Old vs New Floor Raising rPC/g (2025-26)\nr={corr:.6f}")
ax.legend()
plt.tight_layout()
plt.savefig(os.path.join(FIGURES_DIR, "player_impact.png"), dpi=150)
plt.close()
print(f"\n  Saved: player_impact.png")

# --- 6c. Coefficient stability by season ---
print("\n  Coefficient stability by individual season:")
print(f"  {'Season':<10}  {'N':>5}  {'Intercept':>12}  {'Linear':>12}  {'Quadratic':>12}")
print(f"  {'-'*58}")

season_coeffs = {}
for season, yr in SEASONS:
    sdf = all_onball[(all_onball["season"] == season) &
                     (all_onball["possessions"] >= POSS_MIN)].copy()
    if len(sdf) < 20:
        print(f"  {season:<10}  {len(sdf):>5}  {'(skip — too few)':>38}")
        continue

    s_team_pg = season_avgs[season]
    sdf_s = sdf.sort_values("on_ball_rortg").copy()
    sdf_s["cum_plays"] = sdf_s["on_ball_plays_g"].cumsum()
    s_total = sdf_s["on_ball_plays_g"].sum()
    sdf_s["tpn"] = sdf_s["cum_plays"] / s_total * s_team_pg

    marg = np.interp(N_values, sdf_s["tpn"].values, sdf_s["on_ball_rortg"].values)
    cfr  = scipy.integrate.cumulative_trapezoid(-marg / 100, N_values, initial=0)

    s_max_vol = sdf["on_ball_plays_g"].max()
    s_fit_mask = N_values <= (s_max_vol + 2)
    s_hist, s_edges = np.histogram(sdf["on_ball_plays_g"].dropna(), bins=50, range=(0, N_MAX))
    s_centers = (s_edges[:-1] + s_edges[1:]) / 2
    s_dens    = np.interp(N_values, s_centers, s_hist.astype(float))
    s_floor   = np.median(s_dens) * WEIGHT_FLOOR_PCT
    s_w       = np.maximum(s_dens, s_floor)

    sc = np.polyfit(N_values[s_fit_mask], cfr[s_fit_mask], deg=2, w=s_w[s_fit_mask])
    season_coeffs[season] = sc
    print(f"  {season:<10}  {len(sdf):>5}  {sc[2]:>12.6f}  {sc[1]:>12.6f}  {sc[0]:>12.6f}")

print(f"  {'-'*58}")
print(f"  {'POOLED':<10}  {len(pooled):>5}  {NEW_INTERCEPT:>12.6f}  {NEW_LINEAR:>12.6f}  {NEW_QUADRATIC:>12.6f}")
print(f"  {'(OLD)':<10}  {'':>5}  {OLD_INTERCEPT:>12.6f}  {OLD_LINEAR:>12.6f}  {OLD_QUADRATIC:>12.6f}")

# Stability chart
if season_coeffs:
    fig, axes = plt.subplots(3, 1, figsize=(10, 9), sharex=True)
    s_labels   = list(season_coeffs.keys())
    intercepts = [season_coeffs[s][2] for s in s_labels]
    linears    = [season_coeffs[s][1] for s in s_labels]
    quadratics = [season_coeffs[s][0] for s in s_labels]

    for ax, vals, name, new_val, old_val in zip(
        axes,
        [intercepts, linears, quadratics],
        ["FR_INTERCEPT", "FR_LINEAR", "FR_QUADRATIC"],
        [NEW_INTERCEPT, NEW_LINEAR, NEW_QUADRATIC],
        [OLD_INTERCEPT, OLD_LINEAR, OLD_QUADRATIC],
    ):
        ax.plot(s_labels, vals, "o-", color="steelblue", label="Per-season fit")
        ax.axhline(new_val, color="red",    linestyle="--",
                   label=f"Pooled new = {new_val:.6f}")
        ax.axhline(old_val, color="orange", linestyle=":",
                   label=f"Old = {old_val:.6f}")
        ax.set_ylabel(name)
        ax.legend(fontsize=7)
    axes[-1].set_xlabel("Season")
    axes[-1].tick_params(axis="x", rotation=45)
    plt.suptitle("Floor Raising Coefficient Stability by Season")
    plt.tight_layout()
    plt.savefig(os.path.join(FIGURES_DIR, "coefficient_stability.png"), dpi=150)
    plt.close()
    print(f"\n  Saved: coefficient_stability.png")


# ── Step 7: Write methodology doc ─────────────────────────────────────────────
print("\n" + "=" * 72)
print("Step 7: Writing methodology doc")
print("=" * 72)

today = datetime.date.today().strftime("%Y-%m-%d")

doc_lines = [
    "# Floor Raising Regression — Results",
    "",
    f"**Date:** {today}  ",
    f"**Data range:** 2013-14 through 2025-26 (13 seasons)  ",
    f"**Total player-seasons (on-ball data):** {len(all_onball)}  ",
    f"**Regression pool (Poss ≥ 600):** {len(pooled)}  ",
    "",
    "---",
    "",
    "## Average Team On-Ball Plays per Game",
    "",
    "Team games divisor is fully hardcoded: 82 for standard seasons, 72 for 2020-21,",
    "per-team values for 2019-20 (bubble), and `max(Games)` per team only for the",
    "current in-progress season (2025-26).",
    "",
    "| Season | Avg Team OB Plays/g | Avg Team Games |",
    "|--------|---------------------|----------------|",
]
for season, _ in SEASONS:
    doc_lines.append(
        f"| {season} | {season_avgs[season]:.2f} | {season_team_games_avg[season]:.1f} |"
    )
doc_lines += [
    f"| **Grand mean** | **{TEAM_OB_PLAYS_PG:.2f}** | — |",
    "",
    "---",
    "",
    "## Algorithm",
    "",
    "1. Load all 13 season CSVs. Gate to `Has data? On-ball = True`.",
    "   Separate pools: all on-ball players (team totals) vs Poss ≥ 600 (rORTG distribution).",
    "2. Team on-ball plays/g: sum each team's plays, divide by hardcoded team games",
    "   (82 standard / 72 for 2020-21 / per-team for 2019-20 bubble / max(Games) for 2025-26),",
    "   average across teams and seasons → `TEAM_OB_PLAYS_PG`.",
    "3. Sort pooled player-seasons by `On-ball rORTG` ascending. Cumulative sum of",
    "   `On-ball Plays/g` gives the supply curve. Normalize x-axis to team play number",
    "   (0 → `TEAM_OB_PLAYS_PG`).",
    "4. Interpolate marginal rORTG at fine grid (N = 0, 0.1, …). Integrate",
    "   `−marginal_rORTG / 100` (cumulative trapezoid) → floor raising curve.",
    f"5. Fit quadratic, weighted by density histogram with a floor at",
    f"   {WEIGHT_FLOOR_PCT:.0%} of median density. Fit range: 0 to max observed volume + 2.",
    "   Floor ensures high-volume players (Luka/Jokić at 30-42 plays/g) influence the fit.",
    "",
    "---",
    "",
    "## Results",
    "",
    "| Coefficient | Old value | New value | Change |",
    "|-------------|-----------|-----------|--------|",
    f"| FR_INTERCEPT | {OLD_INTERCEPT:.6f} | {NEW_INTERCEPT:.6f} | {NEW_INTERCEPT-OLD_INTERCEPT:+.6f} |",
    f"| FR_LINEAR | {OLD_LINEAR:.6f} | {NEW_LINEAR:.6f} | {NEW_LINEAR-OLD_LINEAR:+.6f} |",
    f"| FR_QUADRATIC | {OLD_QUADRATIC:.6f} | {NEW_QUADRATIC:.6f} | {NEW_QUADRATIC-OLD_QUADRATIC:+.6f} |",
    "",
    "### Fit Quality (RMSE)",
    "",
    "| Range | RMSE (rPC/g) |",
    "|-------|-------------|",
    f"| Dense (1–20 plays/g) | {rmse_dense:.6f} |",
    f"| High-volume (25–{max_volume:.0f} plays/g) | {rmse_high:.6f} |",
    f"| Full (0–{max_volume:.0f} plays/g) | {rmse_full:.6f} |",
    "",
    "---",
    "",
    "## Validation",
    "",
    f"**2025-26 impact** (on-ball players, Poss ≥ 600):  ",
    f"- Correlation (old vs new FR rPC/g): {corr:.6f}  ",
    f"- Mean absolute change: {(new_fr - old_fr).abs().mean():.4f} rPC/g  ",
    f"- Max change: {(new_fr - old_fr).max():+.4f} rPC/g  ",
    f"- Min change: {(new_fr - old_fr).min():+.4f} rPC/g  ",
    "",
    "---",
    "",
    "## Coefficient Stability by Season",
    "",
    "| Season | N | Intercept | Linear | Quadratic |",
    "|--------|---|-----------|--------|-----------|",
]
for season, sc in season_coeffs.items():
    n_s = len(all_onball[(all_onball["season"] == season) &
                          (all_onball["possessions"] >= POSS_MIN)])
    doc_lines.append(
        f"| {season} | {n_s} | {sc[2]:.6f} | {sc[1]:.6f} | {sc[0]:.6f} |"
    )
doc_lines += [
    f"| **Pooled** | **{len(pooled)}** | **{NEW_INTERCEPT:.6f}** |"
    f" **{NEW_LINEAR:.6f}** | **{NEW_QUADRATIC:.6f}** |",
    "",
    "---",
    "",
    "## Figures",
    "",
    "- `team_ob_plays_by_season.png` — avg team on-ball plays/g by season",
    "- `figure4_marginal_rortg.png` — marginal rORTG vs team play number",
    "- `figure5_cumulative_floor_raising.png` — cumulative curve with quadratic fit",
    "  and annotated elite player volumes",
    "- `player_impact.png` — old vs new FR rPC/g scatter (2025-26)",
    "- `coefficient_stability.png` — per-season coefficient values vs pooled",
    "",
    "---",
    "",
    "## When to Re-Run",
    "",
    "Re-run at end of season (not mid-season). The coefficients are stable across seasons.",
    "After reviewing, manually update `FR_INTERCEPT`, `FR_LINEAR`, and `FR_QUADRATIC` in",
    "`docs/calculation_spec.md` and `scripts/calculate/config.py`.",
]

with open(RESULTS_DOC, "w", encoding="utf-8") as f:
    f.write("\n".join(doc_lines) + "\n")

print(f"  Saved: {RESULTS_DOC}")
print()
print("=" * 72)
print("Done.")
print("=" * 72)
