# On-ball volume: displaced plays and the fraction due to the player

**Generated:** 2026-12-06 23:59 UTC  
**Script:** `scripts/analysis/onball_volume_analysis.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9

On-ball plays are isolation, pick-and-roll ball handler, post-up and miscellaneous scoring plays plus half-court passing plays. Net value is points plus the turnover charge, per play, with actual (not padded) passing points. Seasons 2013-14 to 2025-26.

## Equal share

On-ball plays per 75 possessions for each player on the court (the league's on-ball plays ÷ its player possessions × 75), and the on-ball average after the turnover charge.

| Season | Equal share per 75 | Team per 75 | On-ball average |
|---|---|---|---|
| 2013-14 | 12.94 | 64.7 | 0.844 |
| 2014-15 | 12.74 | 63.7 | 0.841 |
| 2015-16 | 12.57 | 62.8 | 0.861 |
| 2016-17 | 12.43 | 62.1 | 0.892 |
| 2017-18 | 11.90 | 59.5 | 0.899 |
| 2018-19 | 11.78 | 58.9 | 0.931 |
| 2019-20 | 11.77 | 58.9 | 0.950 |
| 2020-21 | 11.67 | 58.4 | 0.970 |
| 2021-22 | 11.76 | 58.8 | 0.954 |
| 2022-23 | 11.51 | 57.5 | 0.987 |
| 2023-24 | 11.24 | 56.2 | 0.995 |
| 2024-25 | 11.45 | 57.2 | 0.983 |
| 2025-26 | 11.21 | 56.1 | 0.984 |

## 1. Value of displaced plays

**Luck removal.** For player-seasons with at least 50 on-ball plays, a player's gap from the on-ball average = the average for his volume + his real gap + luck. The average for his volume is a play-weighted quadratic in on-ball plays per 75, since low-usage players are less efficient on the ball. Luck does not repeat from season to season, so the covariance of the same player's gaps in consecutive seasons measures the real spread. The real spread is wider among low-usage players; we fit its square as a straight line in on-ball plays per 75 up to 20, flat above (0.00463 -0.000155 × plays per 75). The noise of a single play comes from the within-season spread left over: 1.25 points.

| On-ball plays per 75 | Pairs | Real spread, measured | Real spread, fitted line |
|---|---|---|---|
| 0–5 | 495 | 0.063 | 0.063 |
| 5–8 | 927 | 0.062 | 0.060 |
| 8–12 | 842 | 0.055 | 0.056 |
| 12–18 | 751 | 0.047 | 0.048 |
| 18–25 | 563 | 0.039 | 0.040 |
| 25–60 | 195 | 0.042 | 0.039 |

We keep a share of his gap from the average for his volume: real spread² ÷ (real spread² + single-play noise² ÷ plays).

| Plays per 75 | Plays | Share kept |
|---|---|---|
| 3 | 120 | 24% |
| 6 | 250 | 37% |
| 11.45 | 500 | 47% |
| 20 | 1,200 | 54% |
| 30 | 2,200 | 68% |

**Check.** For the same player in consecutive seasons, the top and bottom fifth by season-1 gap from the average for his volume: the part we keep against the gap the next season. On held-out pairs, the model is fit on pairs starting in even-numbered seasons and checked on the rest, and the other way round.

*All pairs*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 1506 | +0.156 | +0.040 | +0.044 | -0.175 | -0.043 | -0.044 |
| 300–800 | 1412 | +0.104 | +0.048 | +0.045 | -0.109 | -0.048 | -0.044 |
| 800–1,500 | 658 | +0.089 | +0.049 | +0.046 | -0.074 | -0.040 | -0.037 |
| 1,500+ | 197 | +0.089 | +0.056 | +0.053 | -0.059 | -0.038 | -0.043 |

*Held out, fit on even*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 758 | +0.161 | +0.041 | +0.041 | -0.178 | -0.042 | -0.046 |
| 300–800 | 729 | +0.104 | +0.048 | +0.046 | -0.110 | -0.047 | -0.049 |
| 800–1,500 | 312 | +0.089 | +0.049 | +0.050 | -0.070 | -0.038 | -0.034 |
| 1,500+ | 98 | +0.089 | +0.056 | +0.059 | -0.065 | -0.042 | -0.049 |

*Held out, fit on odd*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 748 | +0.149 | +0.039 | +0.045 | -0.172 | -0.044 | -0.046 |
| 300–800 | 683 | +0.105 | +0.048 | +0.044 | -0.108 | -0.048 | -0.040 |
| 800–1,500 | 346 | +0.088 | +0.050 | +0.044 | -0.077 | -0.042 | -0.042 |
| 1,500+ | 99 | +0.088 | +0.056 | +0.045 | -0.050 | -0.032 | -0.041 |

**Curve.** Every player on the floor is an on-ball option, however many plays he uses. We line up the league's player-seasons from the least to the most efficient (luck removed), each counted by its possessions, and scale the line to one team's on-ball load per 75 possessions. A player above his share takes plays from his teammates' weakest options first, so the value of the k-th play is the value of the player-season at that point. In 2024-25 units (team load 57.2 per 75, equal share 11.4):

| k-th play per 75 | Share of team load | Measured | Luck removed | Cubic fit |
|---|---|---|---|---|
| 0 | 0% | 0.387 | 0.823 | 0.870 |
| 2.5 | 4% | 0.797 | 0.894 | 0.887 |
| 5 | 9% | 0.844 | 0.907 | 0.901 |
| 7.5 | 13% | 0.868 | 0.916 | 0.913 |
| 10 | 17% | 0.887 | 0.924 | 0.923 |
| 11.45 | 20% | 0.895 | 0.927 | 0.928 |
| 15 | 26% | 0.916 | 0.936 | 0.939 |
| 20 | 35% | 0.939 | 0.948 | 0.951 |
| 25 | 44% | 0.960 | 0.958 | 0.959 |
| 30 | 52% | 0.978 | 0.968 | 0.967 |
| 35 | 61% | 0.996 | 0.980 | 0.976 |
| 40 | 70% | 1.013 | 0.991 | 0.987 |
| 45 | 79% | 1.036 | 1.003 | 1.003 |
| 50 | 87% | 1.065 | 1.020 | 1.025 |
| 55 | 96% | 1.111 | 1.052 | 1.055 |

The luck-removed curve crosses the on-ball average at about play 37 of 57. Cubic in q = k ÷ team load, value vs the on-ball average: +0.4463·q^3 -0.6452·q^2 +0.4002·q^1 -0.1127.

![Value of the k-th on-ball play](../scripts/analysis/onball_volume_figures/displaced_value.png)

## 2. Fraction of on-ball volume due to the player

Excess = on-ball plays per 75 − equal share. Pairs of consecutive seasons, 600+ possessions both seasons, no mid-season trade in either. Stayers keep both their own part and their team's part of the excess; movers keep only their own. Fraction = slope of season-2 excess on season-1 excess for movers ÷ the same slope for stayers, each with an age term (the regression idea of step 5, method 2). Volume is measured over hundreds of plays, so sampling noise barely dampens either slope. The covariance ratio (step 5, method 1) comes out lower because movers' season-1 excess is less spread out than stayers' (SD below); it assumes the two groups have the same spread.

| Estimate | Fraction | 90% range |
|---|---|---|
| Covariance ratio (2211 stayer and 650 mover pairs) | 0.73 | 0.63–0.83 |
| Slope ratio, with an age term | 0.93 | 0.89–0.97 |
| Slope ratio, 1,500+ possessions both seasons (2303 pairs) | 0.91 | — |
| Slope ratio, above the equal share in season 1 (1121 pairs) | 0.87 | — |
| Slope ratio, at or below the equal share in season 1 (1740 pairs) | 0.78 | — |

- Stayers: season-1 excess mean -0.08, SD 7.30; season-2 mean +0.24, SD 7.34.
- Movers: season-1 excess mean -0.74, SD 6.48; season-2 mean -0.83, SD 6.65.

Known bias, as in step 5: teams acquire players for what they do, so movers look somewhat more persistent and the fraction runs a little high.

## 3. What it implies for PC (2024-25)

Fraction 0.93, equal share 11.45 per 75, the cubic curve. Volume part per 75 = the gap between the on-ball average and the displaced plays' value, summed over the extra plays due to him (or the missing plays due to him, with the sign reversed).

Extra and missing plays balance across the league, but the curve rises, so each extra play earns less credit than each missing play costs. Before centring, the volume part totals -0.53 points per 100 team possessions. We add the same amount per possession to every player so it nets to zero each season: +0.080 per 75 in 2024-25, +0.071 to +0.088 across 2013-14 to 2025-26. The volume part and measured-curve columns below are centred this way.

Qualified players (Poss ≥ 600), 395: volume part mean -0.01, SD 0.31 per 75; today's Floor raising PC/75 mean +0.00, SD 0.92. Correlation 1.00.

Most of the change comes from how today's curve is built, not from luck removal. The middle column uses the measured curve, with luck left in, on the same basis (per 75, from the equal share, options counted by possessions). Today's curve is per game, measured, weighted by player-season, centred at the unweighted mean of qualified players, and judged against a higher baseline (the higher of the play type's and the half-court average); the per-game formula is also applied to per-75 volume.

| On-ball plays per 75 | Players | Volume part per 75 | Measured curve, same basis | Floor raising PC/75 today |
|---|---|---|---|---|
| 0–5 | 68 | -0.41 | -0.73 | -1.12 |
| 5–10 | 152 | -0.18 | -0.25 | -0.53 |
| 10–15 | 72 | +0.11 | +0.27 | +0.32 |
| 15–20 | 52 | +0.32 | +0.55 | +1.00 |
| 20–25 | 36 | +0.46 | +0.68 | +1.47 |
| 25–30 | 12 | +0.58 | +0.74 | +1.86 |
| 30–+ | 3 | +0.63 | +0.74 | +2.03 |

| Player | Tm | On-ball plays per 75 | Volume part per 75 | Floor raising PC/75 today | Change |
|---|---|---|---|---|---|
| Trae Young | ATL | 33.7 | +0.65 | +2.08 | -1.43 |
| Cade Cunningham | DET | 31.3 | +0.63 | +2.03 | -1.40 |
| Shai Gilgeous-Alexander | OKC | 30.2 | +0.62 | +1.99 | -1.38 |
| James Harden | LAC | 29.7 | +0.61 | +1.97 | -1.36 |
| LaMelo Ball | CHA | 29.0 | +0.60 | +1.95 | -1.34 |
| Luka Dončić | LAL | 29.0 | +0.60 | +1.95 | -1.34 |
| Elfrid Payton | NOP | 28.3 | +0.59 | +1.91 | -1.32 |
| Zion Williamson | NOP | 27.7 | +0.58 | +1.89 | -1.30 |
| Jayson Tatum | BOS | 27.5 | +0.58 | +1.88 | -1.30 |
| Jalen Brunson | NYK | 27.4 | +0.58 | +1.87 | -1.29 |
| Chris Boucher | TOR | 2.8 | -0.52 | -1.37 | +0.85 |
| Jaylen Clark | MIN | 2.4 | -0.55 | -1.44 | +0.89 |
| Derrick Jones Jr. | LAC | 2.4 | -0.56 | -1.46 | +0.90 |
| Julian Phillips | CHI | 2.0 | -0.59 | -1.53 | +0.94 |
| Zeke Nnaji | DEN | 1.8 | -0.61 | -1.57 | +0.96 |

**Total PC/75** with today's Floor raising PC swapped for the volume part: SD 1.98 today, 1.68 after; rank correlation 0.943.

| Rank | Player | Tm | On-ball plays per 75 | Total PC/75 after | Today | Rank today |
|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | 24.7 | +8.07 | +9.24 | 1 |
| 2 | Tyrese Haliburton | IND | 24.2 | +5.65 | +6.80 | 2 |
| 3 | Shai Gilgeous-Alexander | OKC | 30.2 | +5.41 | +6.79 | 3 |
| 4 | Giannis Antetokounmpo | MIL | 24.0 | +4.76 | +5.90 | 4 |
| 5 | Darius Garland | CLE | 23.9 | +4.16 | +5.29 | 5 |
| 6 | Ty Jerome | CLE | 20.7 | +3.89 | +4.83 | 7 |
| 7 | Jalen Brunson | NYK | 27.4 | +3.67 | +4.96 | 6 |
| 8 | Tyus Jones | PHX | 15.2 | +3.26 | +3.76 | 12 |
| 9 | Damian Lillard | MIL | 25.1 | +3.21 | +4.40 | 8 |
| 10 | Chris Paul | SAS | 21.1 | +3.19 | +4.16 | 9 |
| 11 | Stephen Curry | GSW | 20.4 | +3.04 | +3.96 | 10 |
| 12 | Kevin Durant | PHX | 18.2 | +2.80 | +3.55 | 13 |
| 13 | Collin Gillespie | PHX | 15.1 | +2.67 | +3.15 | 24 |
| 14 | Khris Middleton | WAS | 19.8 | +2.57 | +3.45 | 14 |
| 15 | Tre Jones | CHI | 16.1 | +2.54 | +3.12 | 25 |
| 16 | Daniel Gafford | DAL | 6.3 | +2.52 | +2.08 | 47 |
| 17 | Payton Pritchard | BOS | 12.7 | +2.51 | +2.77 | 32 |
| 18 | Tyler Herro | MIA | 18.9 | +2.50 | +3.31 | 19 |
| 19 | Jimmy Butler III | GSW | 19.0 | +2.50 | +3.31 | 18 |
| 20 | Luka Dončić | LAL | 29.0 | +2.49 | +3.83 | 11 |

