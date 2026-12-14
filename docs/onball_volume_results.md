# On-ball volume: displaced plays and the fraction due to the player

**Generated:** 2026-12-14 20:15 UTC  
**Script:** `scripts/analysis/onball_volume_analysis.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9

On-ball plays are isolation, pick-and-roll ball handler, post-up and miscellaneous scoring plays plus half-court passing plays. Net value is points plus the turnover charge, per play, with actual (not padded) passing points. Seasons 2013-14 to 2025-26.

## Equal share

On-ball plays per 75 possessions for each player on the court (the league's on-ball plays ÷ its player possessions × 75), and the on-ball average after the turnover charge.

| Season | Equal share per 75 | Team per 75 | On-ball average |
|---|---|---|---|
| 2013-14 | 8.89 | 44.4 | 0.885 |
| 2014-15 | 8.69 | 43.4 | 0.883 |
| 2015-16 | 8.48 | 42.4 | 0.905 |
| 2016-17 | 8.50 | 42.5 | 0.938 |
| 2017-18 | 8.20 | 41.0 | 0.926 |
| 2018-19 | 8.06 | 40.3 | 0.954 |
| 2019-20 | 7.96 | 39.8 | 0.959 |
| 2020-21 | 7.94 | 39.7 | 0.978 |
| 2021-22 | 7.92 | 39.6 | 0.968 |
| 2022-23 | 7.86 | 39.3 | 0.996 |
| 2023-24 | 7.76 | 38.8 | 0.999 |
| 2024-25 | 7.34 | 36.7 | 0.982 |
| 2025-26 | 7.31 | 36.6 | 0.974 |

## 1. Value of displaced plays

**Luck removal.** For player-seasons with at least 50 on-ball plays, a player's gap from the on-ball average = the average for his volume + his real gap + luck. The average for his volume is a play-weighted quadratic in on-ball plays per 75, since low-usage players are less efficient on the ball. Luck does not repeat from season to season, so the covariance of the same player's gaps in consecutive seasons measures the real spread. The real spread is wider among low-usage players; we fit its square as a straight line in on-ball plays per 75 up to 20, flat above (0.00659 -0.000306 × plays per 75). The noise of a single play comes from the within-season spread left over: 1.11 points.

| On-ball plays per 75 | Pairs | Real spread, measured | Real spread, fitted line |
|---|---|---|---|
| 0–5 | 964 | 0.080 | 0.075 |
| 5–8 | 613 | 0.059 | 0.068 |
| 8–12 | 558 | 0.051 | 0.059 |
| 12–18 | 599 | 0.043 | 0.047 |
| 18–25 | 284 | 0.043 | 0.028 |
| 25–60 | 56 | 0.042 | 0.021 |

We take his gap from the average for his volume over this season and up to two earlier seasons with at least 50 on-ball plays, weighted by plays, with the season before counting 0.7 as much and the one before that 0.5. We keep a share of it: real spread² ÷ (real spread² + the noise of that average). For one season the noise is single-play noise² ÷ plays.

| Plays per 75 | Plays per season | Share kept, one season | Share kept, three seasons like it |
|---|---|---|---|
| 3 | 120 | 35% | 60% |
| 6 | 250 | 49% | 73% |
| 7.336 | 500 | 64% | 83% |
| 20 | 1,200 | 31% | 55% |
| 30 | 2,200 | 45% | 69% |

**Check.** For the same player in consecutive seasons, the top and bottom fifth by season-1 gap from the average for his volume: the part we keep against the gap the next season. On held-out pairs, the model is fit on pairs starting in even-numbered seasons and checked on the rest, and the other way round.

*All pairs*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 1542 | +0.143 | +0.052 | +0.041 | -0.186 | -0.062 | -0.075 |
| 300–800 | 1015 | +0.112 | +0.063 | +0.045 | -0.097 | -0.051 | -0.052 |
| 800–1,500 | 438 | +0.086 | +0.051 | +0.046 | -0.080 | -0.041 | -0.039 |
| 1,500+ | 79 | +0.082 | +0.039 | +0.063 | -0.066 | -0.029 | -0.043 |

*Held out, fit on even*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 758 | +0.145 | +0.052 | +0.042 | -0.182 | -0.064 | -0.073 |
| 300–800 | 511 | +0.115 | +0.064 | +0.043 | -0.095 | -0.048 | -0.055 |
| 800–1,500 | 211 | +0.089 | +0.045 | +0.051 | -0.081 | -0.032 | -0.036 |
| 1,500+ | 41 | +0.068 | +0.013 | +0.054 | -0.067 | -0.012 | -0.041 |

*Held out, fit on odd*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 784 | +0.140 | +0.053 | +0.038 | -0.190 | -0.060 | -0.076 |
| 300–800 | 504 | +0.108 | +0.062 | +0.052 | -0.097 | -0.054 | -0.044 |
| 800–1,500 | 227 | +0.082 | +0.052 | +0.045 | -0.078 | -0.045 | -0.039 |
| 1,500+ | 38 | +0.094 | +0.054 | +0.069 | -0.057 | -0.030 | -0.039 |

**Curve.** Every player on the floor is an on-ball option, however many plays he uses. We line up the league's player-seasons from the least to the most efficient (luck removed), each counted by its possessions, and scale the line to one team's on-ball load per 75 possessions. A player above his share takes plays from his teammates' weakest options first, so the value of the k-th play is the value of the player-season at that point. In 2024-25 units (team load 36.7 per 75, equal share 7.3):

| k-th play per 75 | Share of team load | Measured | Luck removed | Cubic fit |
|---|---|---|---|---|
| 0 | 0% | 0.261 | 0.710 | 0.779 |
| 2.5 | 7% | 0.747 | 0.830 | 0.818 |
| 5 | 14% | 0.815 | 0.857 | 0.851 |
| 7.5 | 20% | 0.855 | 0.877 | 0.877 |
| 10 | 27% | 0.886 | 0.894 | 0.898 |
| 7.34 | 20% | 0.854 | 0.876 | 0.875 |
| 15 | 41% | 0.931 | 0.926 | 0.930 |
| 20 | 55% | 0.971 | 0.957 | 0.956 |
| 25 | 68% | 1.005 | 0.988 | 0.984 |
| 30 | 82% | 1.045 | 1.023 | 1.022 |
| 35 | 95% | 1.110 | 1.070 | 1.080 |

The luck-removed curve crosses the on-ball average at about play 24 of 37. Cubic in q = k ÷ team load, value vs the on-ball average: +0.5749·q^3 -0.8839·q^2 +0.6355·q^1 -0.2032.

![Value of the k-th on-ball play](../scripts/analysis/onball_volume_figures/displaced_value.png)

## 2. Fraction of on-ball volume due to the player

Excess = on-ball plays per 75 − equal share. Pairs of consecutive seasons, 600+ possessions both seasons, no mid-season trade in either. Stayers keep both their own part and their team's part of the excess; movers keep only their own. Fraction = slope of season-2 excess on season-1 excess for movers ÷ the same slope for stayers, each with an age term (the regression idea of step 5, method 2). Volume is measured over hundreds of plays, so sampling noise barely dampens either slope. The covariance ratio (step 5, method 1) comes out lower because movers' season-1 excess is less spread out than stayers' (SD below); it assumes the two groups have the same spread.

| Estimate | Fraction | 90% range |
|---|---|---|
| Covariance ratio (2212 stayer and 651 mover pairs) | 0.67 | 0.58–0.77 |
| Slope ratio, with an age term | 0.91 | 0.87–0.96 |
| Slope ratio, 1,500+ possessions both seasons (2304 pairs) | 0.90 | — |
| Slope ratio, above the equal share in season 1 (1064 pairs) | 0.86 | — |
| Slope ratio, at or below the equal share in season 1 (1799 pairs) | 0.84 | — |

- Stayers: season-1 excess mean -0.19, SD 6.75; season-2 mean +0.05, SD 6.88.
- Movers: season-1 excess mean -0.99, SD 5.80; season-2 mean -1.12, SD 5.91.

Known bias, as in step 5: teams acquire players for what they do, so movers look somewhat more persistent and the fraction runs a little high.

## 3. What it implies for PC (2024-25)

Fraction 0.91, equal share 7.34 per 75, the cubic curve. Volume part per 75 = the gap between the on-ball average and the displaced plays' value, summed over the extra plays due to him (or the missing plays due to him, with the sign reversed).

Extra and missing plays balance across the league, but the curve rises, so each extra play earns less credit than each missing play costs. Before centring, the volume part totals -1.22 points per 100 team possessions. We add the same amount per possession to every player so it nets to zero each season: +0.183 per 75 in 2024-25, +0.143 to +0.188 across 2013-14 to 2025-26. The volume part and measured-curve columns below are centred this way.

Qualified players (Poss ≥ 600), 431: volume part mean -0.08, SD 0.52 per 75. With the curve and share the pipeline uses now (`scripts/calculate/config.py`: share 0.93, curve +0.5509, -0.8204, +0.4994, -0.1313), SD 0.30. Change: mean size 0.196 per 75, largest 0.384.

The measured-curve column uses the curve with luck left in, on the same basis, to show what luck removal changes.

| On-ball plays per 75 | Players | Volume part per 75 | Pipeline today | Measured curve, same basis |
|---|---|---|---|---|
| 0–5 | 245 | -0.48 | -0.28 | -0.64 |
| 5–10 | 88 | +0.18 | +0.12 | +0.36 |
| 10–15 | 46 | +0.58 | +0.34 | +0.77 |
| 15–20 | 35 | +0.77 | +0.44 | +0.90 |
| 20–25 | 12 | +0.87 | +0.49 | +0.92 |
| 25–30 | 5 | +0.86 | +0.48 | +0.86 |

| Player | Tm | On-ball plays per 75 | Volume part per 75 | Pipeline today | Change |
|---|---|---|---|---|---|
| Shai Gilgeous-Alexander | OKC | 28.5 | +0.80 | +0.45 | +0.36 |
| Cade Cunningham | DET | 25.5 | +0.87 | +0.49 | +0.38 |
| Jalen Brunson | NYK | 25.4 | +0.87 | +0.49 | +0.38 |
| Trae Young | ATL | 25.4 | +0.87 | +0.49 | +0.38 |
| James Harden | LAC | 25.0 | +0.88 | +0.49 | +0.38 |
| LaMelo Ball | CHA | 24.1 | +0.88 | +0.50 | +0.38 |
| Luka Dončić | LAL | 23.8 | +0.88 | +0.50 | +0.38 |
| Jayson Tatum | BOS | 23.2 | +0.88 | +0.50 | +0.38 |
| Zion Williamson | NOP | 22.2 | +0.88 | +0.50 | +0.38 |
| Anthony Edwards | MIN | 22.2 | +0.88 | +0.50 | +0.38 |
| Mouhamed Gueye | ATL | 0.5 | -0.75 | -0.46 | -0.30 |
| Maxi Kleber | DAL | 0.4 | -0.77 | -0.47 | -0.30 |
| John Konchar | MEM | 0.3 | -0.80 | -0.49 | -0.31 |
| Nicolas Batum | LAC | 0.2 | -0.81 | -0.49 | -0.32 |
| Alex Len | LAL | 0.2 | -0.82 | -0.50 | -0.32 |

**Total rPC/75** with the pipeline's volume part swapped for this one: SD 1.73 today, 1.82 after; rank correlation 0.9919.

| Rank | Player | Tm | On-ball plays per 75 | Total rPC/75 after | Today | Rank today |
|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | 13.7 | +7.50 | +7.23 | 1 |
| 2 | Shai Gilgeous-Alexander | OKC | 28.5 | +6.57 | +6.22 | 2 |
| 3 | Tyrese Haliburton | IND | 15.5 | +6.13 | +5.82 | 3 |
| 4 | Giannis Antetokounmpo | MIL | 20.0 | +5.32 | +4.95 | 4 |
| 5 | Jimmy Butler III | GSW | 12.6 | +4.52 | +4.27 | 5 |
| 6 | Ty Jerome | CLE | 16.2 | +4.47 | +4.15 | 6 |
| 7 | Darius Garland | CLE | 19.3 | +4.47 | +4.10 | 7 |
| 8 | Tre Jones | CHI | 8.6 | +3.87 | +3.76 | 8 |
| 9 | Stephen Curry | GSW | 15.5 | +3.81 | +3.50 | 9 |
| 10 | Jalen Brunson | NYK | 25.4 | +3.80 | +3.42 | 10 |
| 11 | Damian Lillard | MIL | 21.4 | +3.75 | +3.37 | 11 |
| 12 | Luka Dončić | LAL | 23.8 | +3.58 | +3.19 | 12 |
| 13 | Devin Booker | PHX | 17.3 | +3.27 | +2.93 | 15 |
| 14 | Donovan Mitchell | CLE | 21.5 | +3.24 | +2.86 | 17 |
| 15 | Tyler Herro | MIA | 14.8 | +3.16 | +2.86 | 16 |
| 16 | Payton Pritchard | BOS | 9.2 | +3.16 | +3.02 | 14 |
| 17 | LeBron James | LAL | 18.5 | +3.08 | +2.72 | 18 |
| 18 | Kevin Durant | PHX | 14.5 | +2.98 | +2.69 | 19 |
| 19 | Jayson Tatum | BOS | 23.2 | +2.93 | +2.55 | 21 |
| 20 | Kai Jones | DAL | 2.3 | +2.90 | +3.09 | 13 |

