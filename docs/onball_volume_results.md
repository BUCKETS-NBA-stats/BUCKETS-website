# On-ball volume: displaced plays and the fraction due to the player

**Generated:** 2026-12-20 21:42 UTC  
**Script:** `scripts/analysis/onball_volume_analysis.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9

On-ball plays are isolation, pick-and-roll ball handler, post-up and miscellaneous scoring plays plus half-court passing plays. Net value is points plus the turnover charge, per play, with actual (not padded) passing points. Seasons 2013-14 to 2025-26.

## Equal share

On-ball plays per 75 possessions for each player on the court (the league's on-ball plays ÷ its player possessions × 75), and the on-ball average after the turnover charge.

| Season | Equal share per 75 | Team per 75 | On-ball average |
|---|---|---|---|
| 2013-14 | 9.36 | 46.8 | 0.834 |
| 2014-15 | 9.14 | 45.7 | 0.835 |
| 2015-16 | 8.93 | 44.6 | 0.856 |
| 2016-17 | 8.91 | 44.5 | 0.891 |
| 2017-18 | 8.52 | 42.6 | 0.874 |
| 2018-19 | 8.38 | 41.9 | 0.904 |
| 2019-20 | 8.34 | 41.7 | 0.907 |
| 2020-21 | 8.30 | 41.5 | 0.929 |
| 2021-22 | 8.29 | 41.4 | 0.920 |
| 2022-23 | 8.21 | 41.1 | 0.947 |
| 2023-24 | 8.09 | 40.5 | 0.952 |
| 2024-25 | 7.78 | 38.9 | 0.936 |
| 2025-26 | 7.74 | 38.7 | 0.928 |

## 1. Value of displaced plays

**Luck removal.** For player-seasons with at least 50 on-ball plays, a player's gap from the on-ball average = the average for his volume + his real gap + luck. The average for his volume is a play-weighted quadratic in on-ball plays per 75, since low-usage players are less efficient on the ball. Luck does not repeat from season to season, so the covariance of the same player's gaps in consecutive seasons measures the real spread. The real spread is wider among low-usage players; we fit its square as a straight line in on-ball plays per 75 up to 20, flat above (0.00529 -0.000199 × plays per 75). The noise of a single play comes from the within-season spread left over: 1.11 points.

| On-ball plays per 75 | Pairs | Real spread, measured | Real spread, fitted line |
|---|---|---|---|
| 0–5 | 953 | 0.072 | 0.068 |
| 5–8 | 604 | 0.056 | 0.063 |
| 8–12 | 560 | 0.052 | 0.058 |
| 12–18 | 613 | 0.047 | 0.049 |
| 18–25 | 324 | 0.044 | 0.039 |
| 25–60 | 75 | 0.049 | 0.036 |

We take his gap from the average for his volume over this season and up to two earlier seasons with at least 50 on-ball plays, weighted by plays, with the season before counting 0.7 as much and the one before that 0.5. We keep a share of it: real spread² ÷ (real spread² + the noise of that average). For one season the noise is single-play noise² ÷ plays.

| Plays per 75 | Plays per season | Share kept, one season | Share kept, three seasons like it |
|---|---|---|---|
| 3 | 120 | 31% | 56% |
| 6 | 250 | 45% | 70% |
| 7.78 | 500 | 60% | 81% |
| 20 | 1,200 | 56% | 78% |
| 30 | 2,200 | 70% | 87% |

**Check.** For the same player in consecutive seasons, the top and bottom fifth by season-1 gap from the average for his volume: the part we keep against the gap the next season. On held-out pairs, the model is fit on pairs starting in even-numbered seasons and checked on the rest, and the other way round.

*All pairs*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 1537 | +0.141 | +0.047 | +0.031 | -0.181 | -0.054 | -0.065 |
| 300–800 | 1044 | +0.111 | +0.062 | +0.053 | -0.099 | -0.052 | -0.053 |
| 800–1,500 | 457 | +0.088 | +0.057 | +0.047 | -0.081 | -0.050 | -0.038 |
| 1,500+ | 91 | +0.085 | +0.055 | +0.066 | -0.063 | -0.038 | -0.038 |

*Held out, fit on even*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 754 | +0.144 | +0.044 | +0.035 | -0.178 | -0.053 | -0.067 |
| 300–800 | 537 | +0.112 | +0.061 | +0.052 | -0.098 | -0.049 | -0.063 |
| 800–1,500 | 217 | +0.089 | +0.055 | +0.047 | -0.079 | -0.047 | -0.034 |
| 1,500+ | 45 | +0.077 | +0.050 | +0.054 | -0.075 | -0.046 | -0.039 |

*Held out, fit on odd*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 783 | +0.137 | +0.050 | +0.027 | -0.183 | -0.055 | -0.063 |
| 300–800 | 507 | +0.109 | +0.063 | +0.053 | -0.099 | -0.055 | -0.041 |
| 800–1,500 | 240 | +0.088 | +0.060 | +0.046 | -0.083 | -0.055 | -0.044 |
| 1,500+ | 46 | +0.093 | +0.058 | +0.070 | -0.049 | -0.031 | -0.044 |

**Curve.** Every player on the floor is an on-ball option, however many plays he uses. We line up the league's player-seasons from the least to the most efficient (luck removed), each counted by its possessions, and scale the line to one team's on-ball load per 75 possessions. A player above his share takes plays from his teammates' weakest options first, so the value of the k-th play is the value of the player-season at that point. In 2024-25 units (team load 38.9 per 75, equal share 7.8):

| k-th play per 75 | Share of team load | Measured | Luck removed | Cubic fit |
|---|---|---|---|---|
| 0 | 0% | 0.256 | 0.680 | 0.738 |
| 2.5 | 6% | 0.696 | 0.782 | 0.772 |
| 5 | 13% | 0.759 | 0.804 | 0.800 |
| 7.5 | 19% | 0.799 | 0.823 | 0.823 |
| 10 | 26% | 0.828 | 0.839 | 0.843 |
| 7.78 | 20% | 0.803 | 0.825 | 0.826 |
| 15 | 39% | 0.875 | 0.869 | 0.874 |
| 20 | 51% | 0.913 | 0.902 | 0.900 |
| 25 | 64% | 0.951 | 0.932 | 0.927 |
| 30 | 77% | 0.986 | 0.966 | 0.965 |
| 35 | 90% | 1.034 | 1.008 | 1.018 |

The luck-removed curve crosses the on-ball average at about play 26 of 39. Cubic in q = k ÷ team load, value vs the on-ball average: +0.5594·q^3 -0.7996·q^2 +0.5781·q^1 -0.1986.

![Value of the k-th on-ball play](../scripts/analysis/onball_volume_figures/displaced_value.png)

## 2. Fraction of on-ball volume due to the player

Excess = on-ball plays per 75 − equal share. Pairs of consecutive seasons, 600+ possessions both seasons, no mid-season trade in either. Stayers keep both their own part and their team's part of the excess; movers keep only their own. Fraction = slope of season-2 excess on season-1 excess for movers ÷ the same slope for stayers, each with an age term (the regression idea of step 5, method 2). Volume is measured over hundreds of plays, so sampling noise barely dampens either slope. The covariance ratio (step 5, method 1) comes out lower because movers' season-1 excess is less spread out than stayers' (SD below); it assumes the two groups have the same spread.

| Estimate | Fraction | 90% range |
|---|---|---|
| Covariance ratio (2212 stayer and 651 mover pairs) | 0.68 | 0.59–0.77 |
| Slope ratio, with an age term | 0.91 | 0.87–0.96 |
| Slope ratio, 1,500+ possessions both seasons (2304 pairs) | 0.90 | — |
| Slope ratio, above the equal share in season 1 (1068 pairs) | 0.85 | — |
| Slope ratio, at or below the equal share in season 1 (1795 pairs) | 0.82 | — |

- Stayers: season-1 excess mean -0.20, SD 7.02; season-2 mean +0.04, SD 7.14.
- Movers: season-1 excess mean -1.02, SD 6.04; season-2 mean -1.15, SD 6.15.

Known bias, as in step 5: teams acquire players for what they do, so movers look somewhat more persistent and the fraction runs a little high.

## 3. What it implies for PC (2024-25)

Fraction 0.91, equal share 7.78 per 75, the cubic curve. Volume part per 75 = the gap between the on-ball average and the displaced plays' value, summed over the extra plays due to him (or the missing plays due to him, with the sign reversed).

Extra and missing plays balance across the league, but the curve rises, so each extra play earns less credit than each missing play costs. Before centring, the volume part totals -1.18 points per 100 team possessions. We add the same amount per possession to every player so it nets to zero each season: +0.176 per 75 in 2024-25, +0.140 to +0.185 across 2013-14 to 2025-26. The volume part and measured-curve columns below are centred this way.

Qualified players (Poss ≥ 600), 431: volume part mean -0.09, SD 0.56 per 75. With the curve and share the pipeline uses now (`scripts/calculate/config.py`: share 0.91, curve +0.5749, -0.8839, +0.6355, -0.2032), SD 0.54. Change: mean size 0.020 per 75, largest 0.074.

The measured-curve column uses the curve with luck left in, on the same basis, to show what luck removal changes.

| On-ball plays per 75 | Players | Volume part per 75 | Pipeline today | Measured curve, same basis |
|---|---|---|---|---|
| 0–5 | 242 | -0.52 | -0.51 | -0.69 |
| 5–10 | 85 | +0.15 | +0.16 | +0.32 |
| 10–15 | 44 | +0.57 | +0.55 | +0.78 |
| 15–20 | 41 | +0.82 | +0.78 | +0.97 |
| 20–25 | 12 | +0.97 | +0.90 | +1.02 |
| 25–30 | 7 | +0.99 | +0.91 | +0.96 |

| Player | Tm | On-ball plays per 75 | Volume part per 75 | Pipeline today | Change |
|---|---|---|---|---|---|
| Shai Gilgeous-Alexander | OKC | 29.2 | +0.94 | +0.87 | +0.07 |
| Trae Young | ATL | 27.3 | +0.98 | +0.91 | +0.07 |
| Cade Cunningham | DET | 26.7 | +0.99 | +0.92 | +0.07 |
| James Harden | LAC | 26.4 | +0.99 | +0.92 | +0.07 |
| Jalen Brunson | NYK | 25.8 | +1.00 | +0.92 | +0.07 |
| LaMelo Ball | CHA | 25.2 | +1.00 | +0.93 | +0.07 |
| Luka Dončić | LAL | 25.1 | +1.00 | +0.93 | +0.07 |
| Jayson Tatum | BOS | 24.2 | +1.00 | +0.92 | +0.07 |
| Zion Williamson | NOP | 23.2 | +0.99 | +0.92 | +0.07 |
| Anthony Edwards | MIN | 22.7 | +0.98 | +0.91 | +0.07 |
| Vít Krejčí | ATL | 3.4 | -0.36 | -0.34 | -0.02 |
| Naz Reid | MIN | 3.4 | -0.36 | -0.34 | -0.02 |
| A.J. Lawson | TOR | 3.4 | -0.36 | -0.34 | -0.02 |
| Hunter Tyson | DEN | 3.4 | -0.36 | -0.34 | -0.02 |
| Josh Okogie | CHA | 3.3 | -0.36 | -0.34 | -0.02 |
| Zeke Nnaji | DEN | 0.6 | -0.80 | -0.79 | -0.01 |
| Maxi Kleber | DAL | 0.6 | -0.80 | -0.79 | -0.01 |
| John Konchar | MEM | 0.5 | -0.82 | -0.81 | -0.01 |
| Alex Len | LAL | 0.4 | -0.84 | -0.82 | -0.01 |
| Nicolas Batum | LAC | 0.4 | -0.84 | -0.83 | -0.01 |

**Total rPC/75** with the pipeline's volume part swapped for this one: SD 1.99 today, 2.00 after; rank correlation 0.9999.

| Rank | Player | Tm | On-ball plays per 75 | Total rPC/75 after | Today | Rank today |
|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | 14.6 | +7.80 | +7.78 | 1 |
| 2 | Shai Gilgeous-Alexander | OKC | 29.2 | +7.63 | +7.56 | 2 |
| 3 | Giannis Antetokounmpo | MIL | 20.7 | +6.33 | +6.28 | 3 |
| 4 | Tyrese Haliburton | IND | 16.0 | +6.05 | +6.02 | 4 |
| 5 | Darius Garland | CLE | 20.4 | +4.98 | +4.92 | 5 |
| 6 | Ty Jerome | CLE | 17.1 | +4.88 | +4.84 | 6 |
| 7 | Jimmy Butler III | GSW | 13.2 | +4.66 | +4.64 | 7 |
| 8 | Jalen Brunson | NYK | 25.8 | +4.56 | +4.48 | 8 |
| 9 | Luka Dončić | LAL | 25.1 | +4.48 | +4.41 | 9 |
| 10 | Damian Lillard | MIL | 22.6 | +4.33 | +4.26 | 10 |
| 11 | Stephen Curry | GSW | 16.2 | +4.29 | +4.25 | 11 |
| 12 | Donovan Mitchell | CLE | 22.3 | +4.11 | +4.04 | 12 |
| 13 | Devin Booker | PHX | 18.3 | +3.87 | +3.82 | 13 |
| 14 | Jayson Tatum | BOS | 24.2 | +3.78 | +3.71 | 14 |
| 15 | Tyler Herro | MIA | 15.8 | +3.71 | +3.67 | 15 |
| 16 | LeBron James | LAL | 19.8 | +3.64 | +3.58 | 16 |
| 17 | Zion Williamson | NOP | 23.2 | +3.59 | +3.52 | 17 |
| 18 | Kevin Durant | PHX | 15.2 | +3.54 | +3.51 | 18 |
| 19 | DeMar DeRozan | SAC | 17.2 | +3.33 | +3.29 | 20 |
| 20 | Tre Jones | CHI | 9.0 | +3.32 | +3.32 | 19 |

