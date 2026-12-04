# Floor Raising Regression — Results

**Date:** 2026-04-14  
**Data range:** 2013-14 through 2025-26 (13 seasons)  
**Total player-seasons (on-ball data):** 5110  
**Regression pool (Poss ≥ 600):** 4909  

---

## Average Team On-Ball Plays per Game

Team games divisor is fully hardcoded: 82 for standard seasons, 72 for 2020-21,
per-team values for 2019-20 (bubble), and `max(Games)` per team only for the
current in-progress season (2025-26).

| Season | Avg Team OB Plays/g | Avg Team Games |
|--------|---------------------|----------------|
| 2013-14 | 80.98 | 82.0 |
| 2014-15 | 79.84 | 82.0 |
| 2015-16 | 80.19 | 82.0 |
| 2016-17 | 79.23 | 82.0 |
| 2017-18 | 76.32 | 82.0 |
| 2018-19 | 77.82 | 82.0 |
| 2019-20 | 77.83 | 70.6 |
| 2020-21 | 75.76 | 72.0 |
| 2021-22 | 75.83 | 82.0 |
| 2022-23 | 75.48 | 82.0 |
| 2023-24 | 72.59 | 82.0 |
| 2024-25 | 74.51 | 82.0 |
| 2025-26 | 73.91 | 78.6 |
| **Grand mean** | **76.95** | — |

---

## Algorithm

1. Load all 13 season CSVs. Gate to `Has data? On-ball = True`.
   Separate pools: all on-ball players (team totals) vs Poss ≥ 600 (rORTG distribution).
2. Team on-ball plays/g: sum each team's plays, divide by hardcoded team games
   (82 standard / 72 for 2020-21 / per-team for 2019-20 bubble / max(Games) for 2025-26),
   average across teams and seasons → `TEAM_OB_PLAYS_PG`.
3. Sort pooled player-seasons by `On-ball rORTG` ascending. Cumulative sum of
   `On-ball Plays/g` gives the supply curve. Normalize x-axis to team play number
   (0 → `TEAM_OB_PLAYS_PG`).
4. Interpolate marginal rORTG at fine grid (N = 0, 0.1, …). Integrate
   `−marginal_rORTG / 100` (cumulative trapezoid) → floor raising curve.
5. Fit quadratic, weighted by density histogram with a floor at
   20% of median density. Fit range: 0 to max observed volume + 2.
   Floor ensures high-volume players (Luka/Jokić at 30-42 plays/g) influence the fit.

---

## Results

| Coefficient | Old value | New value | Change |
|-------------|-----------|-----------|--------|
| FR_INTERCEPT | 0.308596 | 0.189572 | -0.119024 |
| FR_LINEAR | 0.116029 | 0.227392 | +0.111363 |
| FR_QUADRATIC | -0.001420 | -0.003175 | -0.001755 |

### Fit Quality (RMSE)

| Range | RMSE (PC/g) |
|-------|-------------|
| Dense (1–20 plays/g) | 0.037151 |
| High-volume (25–41 plays/g) | 0.405626 |
| Full (0–41 plays/g) | 0.254658 |

---

## Validation

**2025-26 impact** (on-ball players, Poss ≥ 600):  
- Correlation (old vs new FR PC/g): 0.999657  
- Mean absolute change: 0.3515 PC/g  
- Max change: +1.0873 PC/g  
- Min change: -0.5701 PC/g  

---

## Coefficient Stability by Season

| Season | N | Intercept | Linear | Quadratic |
|--------|---|-----------|--------|-----------|
| 2013-14 | 358 | 0.193974 | 0.239377 | -0.003159 |
| 2014-15 | 379 | 0.136860 | 0.255534 | -0.003686 |
| 2015-16 | 372 | 0.172253 | 0.244796 | -0.003433 |
| 2016-17 | 361 | 0.200363 | 0.247206 | -0.003269 |
| 2017-18 | 372 | 0.198167 | 0.246085 | -0.003639 |
| 2018-19 | 380 | 0.182037 | 0.224896 | -0.003315 |
| 2019-20 | 376 | 0.147915 | 0.230256 | -0.003482 |
| 2020-21 | 369 | 0.206668 | 0.234030 | -0.003718 |
| 2021-22 | 401 | 0.186806 | 0.210302 | -0.003078 |
| 2022-23 | 383 | 0.211757 | 0.219632 | -0.003493 |
| 2023-24 | 372 | 0.149825 | 0.215801 | -0.003338 |
| 2024-25 | 395 | 0.169383 | 0.212275 | -0.003000 |
| 2025-26 | 391 | 0.143500 | 0.214848 | -0.003153 |
| **Pooled** | **4909** | **0.189572** | **0.227392** | **-0.003175** |

---

## Figures

- `team_ob_plays_by_season.png` — avg team on-ball plays/g by season
- `figure4_marginal_rortg.png` — marginal rORTG vs team play number
- `figure5_cumulative_floor_raising.png` — cumulative curve with quadratic fit
  and annotated elite player volumes
- `player_impact.png` — old vs new FR PC/g scatter (2025-26)
- `coefficient_stability.png` — per-season coefficient values vs pooled

---

## When to Re-Run

Re-run at end of season (not mid-season). The coefficients are stable across seasons.
After reviewing, manually update `FR_INTERCEPT`, `FR_LINEAR`, and `FR_QUADRATIC` in
`docs/calculation_spec.md` and `scripts/calculate/config.py`.
