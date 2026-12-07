# On-ball volume: displaced plays and the fraction due to the player

**Generated:** 2026-12-07 22:34 UTC  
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
| 2018-19 | 11.78 | 58.9 | 0.930 |
| 2019-20 | 11.77 | 58.9 | 0.950 |
| 2020-21 | 11.67 | 58.4 | 0.970 |
| 2021-22 | 11.76 | 58.8 | 0.954 |
| 2022-23 | 11.51 | 57.5 | 0.987 |
| 2023-24 | 11.26 | 56.3 | 0.995 |
| 2024-25 | 11.44 | 57.2 | 0.982 |
| 2025-26 | 11.34 | 56.7 | 0.975 |

## 1. Value of displaced plays

**Luck removal.** For player-seasons with at least 50 on-ball plays, a player's gap from the on-ball average = the average for his volume + his real gap + luck. The average for his volume is a play-weighted quadratic in on-ball plays per 75, since low-usage players are less efficient on the ball. Luck does not repeat from season to season, so the covariance of the same player's gaps in consecutive seasons measures the real spread. The real spread is wider among low-usage players; we fit its square as a straight line in on-ball plays per 75 up to 20, flat above (0.00466 -0.000159 × plays per 75). The noise of a single play comes from the within-season spread left over: 1.25 points.

| On-ball plays per 75 | Pairs | Real spread, measured | Real spread, fitted line |
|---|---|---|---|
| 0–5 | 495 | 0.062 | 0.063 |
| 5–8 | 928 | 0.063 | 0.060 |
| 8–12 | 842 | 0.054 | 0.056 |
| 12–18 | 750 | 0.046 | 0.048 |
| 18–25 | 564 | 0.040 | 0.040 |
| 25–60 | 195 | 0.041 | 0.039 |

We take his gap from the average for his volume over this season and up to two earlier seasons with at least 50 on-ball plays, weighted by plays, with the season before counting 0.7 as much and the one before that 0.5. We keep a share of it: real spread² ÷ (real spread² + the noise of that average). For one season the noise is single-play noise² ÷ plays.

| Plays per 75 | Plays per season | Share kept, one season | Share kept, three seasons like it |
|---|---|---|---|
| 3 | 120 | 24% | 47% |
| 6 | 250 | 37% | 62% |
| 11.44 | 500 | 47% | 72% |
| 20 | 1,200 | 53% | 76% |
| 30 | 2,200 | 67% | 85% |

**Check.** For the same player in consecutive seasons, the top and bottom fifth by season-1 gap from the average for his volume: the part we keep against the gap the next season. On held-out pairs, the model is fit on pairs starting in even-numbered seasons and checked on the rest, and the other way round.

*All pairs*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 1507 | +0.157 | +0.042 | +0.043 | -0.175 | -0.048 | -0.045 |
| 300–800 | 1410 | +0.105 | +0.049 | +0.044 | -0.109 | -0.050 | -0.044 |
| 800–1,500 | 660 | +0.089 | +0.051 | +0.046 | -0.074 | -0.039 | -0.036 |
| 1,500+ | 197 | +0.088 | +0.055 | +0.053 | -0.059 | -0.038 | -0.043 |

*Held out, fit on even*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 760 | +0.162 | +0.044 | +0.039 | -0.177 | -0.049 | -0.047 |
| 300–800 | 729 | +0.105 | +0.049 | +0.046 | -0.110 | -0.048 | -0.048 |
| 800–1,500 | 312 | +0.089 | +0.051 | +0.049 | -0.069 | -0.038 | -0.033 |
| 1,500+ | 98 | +0.088 | +0.057 | +0.059 | -0.066 | -0.042 | -0.044 |

*Held out, fit on odd*

| Season-1 plays | Pairs | Top fifth: season-1 gap | Kept | Next season | Bottom fifth: season-1 gap | Kept | Next season |
|---|---|---|---|---|---|---|---|
| 50–300 | 747 | +0.150 | +0.040 | +0.046 | -0.172 | -0.047 | -0.045 |
| 300–800 | 681 | +0.105 | +0.048 | +0.043 | -0.107 | -0.052 | -0.039 |
| 800–1,500 | 348 | +0.088 | +0.050 | +0.044 | -0.077 | -0.040 | -0.043 |
| 1,500+ | 99 | +0.087 | +0.052 | +0.045 | -0.051 | -0.032 | -0.041 |

**Curve.** Every player on the floor is an on-ball option, however many plays he uses. We line up the league's player-seasons from the least to the most efficient (luck removed), each counted by its possessions, and scale the line to one team's on-ball load per 75 possessions. A player above his share takes plays from his teammates' weakest options first, so the value of the k-th play is the value of the player-season at that point. In 2024-25 units (team load 57.2 per 75, equal share 11.4):

| k-th play per 75 | Share of team load | Measured | Luck removed | Cubic fit |
|---|---|---|---|---|
| 0 | 0% | 0.345 | 0.775 | 0.851 |
| 2.5 | 4% | 0.795 | 0.881 | 0.871 |
| 5 | 9% | 0.842 | 0.898 | 0.889 |
| 7.5 | 13% | 0.866 | 0.910 | 0.903 |
| 10 | 17% | 0.885 | 0.918 | 0.916 |
| 11.44 | 20% | 0.894 | 0.923 | 0.922 |
| 15 | 26% | 0.914 | 0.931 | 0.935 |
| 20 | 35% | 0.937 | 0.945 | 0.949 |
| 25 | 44% | 0.958 | 0.956 | 0.958 |
| 30 | 52% | 0.977 | 0.967 | 0.967 |
| 35 | 61% | 0.995 | 0.979 | 0.975 |
| 40 | 70% | 1.012 | 0.992 | 0.987 |
| 45 | 79% | 1.035 | 1.006 | 1.004 |
| 50 | 87% | 1.064 | 1.022 | 1.028 |
| 55 | 96% | 1.110 | 1.057 | 1.062 |

The luck-removed curve crosses the on-ball average at about play 37 of 57. Cubic in q = k ÷ team load, value vs the on-ball average: +0.5509·q^3 -0.8204·q^2 +0.4994·q^1 -0.1313.

![Value of the k-th on-ball play](../scripts/analysis/onball_volume_figures/displaced_value.png)

## 2. Fraction of on-ball volume due to the player

Excess = on-ball plays per 75 − equal share. Pairs of consecutive seasons, 600+ possessions both seasons, no mid-season trade in either. Stayers keep both their own part and their team's part of the excess; movers keep only their own. Fraction = slope of season-2 excess on season-1 excess for movers ÷ the same slope for stayers, each with an age term (the regression idea of step 5, method 2). Volume is measured over hundreds of plays, so sampling noise barely dampens either slope. The covariance ratio (step 5, method 1) comes out lower because movers' season-1 excess is less spread out than stayers' (SD below); it assumes the two groups have the same spread.

| Estimate | Fraction | 90% range |
|---|---|---|
| Covariance ratio (2212 stayer and 651 mover pairs) | 0.73 | 0.63–0.83 |
| Slope ratio, with an age term | 0.93 | 0.89–0.97 |
| Slope ratio, 1,500+ possessions both seasons (2304 pairs) | 0.92 | — |
| Slope ratio, above the equal share in season 1 (1121 pairs) | 0.88 | — |
| Slope ratio, at or below the equal share in season 1 (1742 pairs) | 0.79 | — |

- Stayers: season-1 excess mean -0.08, SD 7.30; season-2 mean +0.24, SD 7.34.
- Movers: season-1 excess mean -0.74, SD 6.47; season-2 mean -0.84, SD 6.66.

Known bias, as in step 5: teams acquire players for what they do, so movers look somewhat more persistent and the fraction runs a little high.

## 3. What it implies for PC (2024-25)

Fraction 0.93, equal share 11.44 per 75, the cubic curve. Volume part per 75 = the gap between the on-ball average and the displaced plays' value, summed over the extra plays due to him (or the missing plays due to him, with the sign reversed).

Extra and missing plays balance across the league, but the curve rises, so each extra play earns less credit than each missing play costs. Before centring, the volume part totals -0.64 points per 100 team possessions. We add the same amount per possession to every player so it nets to zero each season: +0.096 per 75 in 2024-25, +0.086 to +0.105 across 2013-14 to 2025-26. The volume part and measured-curve columns below are centred this way.

Qualified players (Poss ≥ 600), 431: volume part mean -0.06, SD 0.36 per 75. With the curve and share the pipeline uses now (`scripts/calculate/config.py`: share 0.93, curve +0.4463, -0.6452, +0.4002, -0.1127), SD 0.33. Change: mean size 0.027 per 75, largest 0.098.

The measured-curve column uses the curve with luck left in, on the same basis, to show what luck removal changes.

| On-ball plays per 75 | Players | Volume part per 75 | Pipeline today | Measured curve, same basis |
|---|---|---|---|---|
| 0–5 | 99 | -0.50 | -0.45 | -0.82 |
| 5–10 | 156 | -0.19 | -0.18 | -0.26 |
| 10–15 | 74 | +0.13 | +0.11 | +0.27 |
| 15–20 | 51 | +0.36 | +0.33 | +0.56 |
| 20–25 | 36 | +0.50 | +0.46 | +0.68 |
| 25–30 | 12 | +0.61 | +0.58 | +0.74 |
| 30–+ | 3 | +0.66 | +0.63 | +0.75 |

| Player | Tm | On-ball plays per 75 | Volume part per 75 | Pipeline today | Change |
|---|---|---|---|---|---|
| Trae Young | ATL | 33.7 | +0.68 | +0.65 | +0.03 |
| Cade Cunningham | DET | 31.3 | +0.66 | +0.63 | +0.03 |
| Shai Gilgeous-Alexander | OKC | 30.2 | +0.65 | +0.62 | +0.03 |
| James Harden | LAC | 29.7 | +0.64 | +0.61 | +0.03 |
| Luka Dončić | LAL | 29.3 | +0.64 | +0.61 | +0.03 |
| LaMelo Ball | CHA | 29.0 | +0.64 | +0.60 | +0.03 |
| Elfrid Payton | NOP | 28.3 | +0.63 | +0.59 | +0.03 |
| Zion Williamson | NOP | 27.7 | +0.62 | +0.58 | +0.03 |
| Jayson Tatum | BOS | 27.5 | +0.61 | +0.58 | +0.03 |
| Jalen Brunson | NYK | 27.4 | +0.61 | +0.58 | +0.03 |
| Tyrese Maxey | PHI | 22.5 | +0.52 | +0.48 | +0.04 |
| Dennis Schröder | DET | 22.4 | +0.51 | +0.48 | +0.04 |
| D'Angelo Russell | BKN | 22.2 | +0.51 | +0.47 | +0.04 |
| Jared Butler | PHI | 22.2 | +0.51 | +0.47 | +0.04 |
| Franz Wagner | ORL | 22.2 | +0.51 | +0.47 | +0.04 |
| Dominick Barlow | ATL | 1.2 | -0.75 | -0.67 | -0.08 |
| Christian Koloko | LAL | 1.0 | -0.78 | -0.69 | -0.09 |
| Keion Brooks Jr. | NOP | 0.9 | -0.78 | -0.70 | -0.09 |
| Hunter Tyson | DEN | 0.9 | -0.79 | -0.70 | -0.09 |
| Doug McDermott | SAC | 0.3 | -0.86 | -0.77 | -0.10 |

**Total rPC/75** with the pipeline's volume part swapped for this one: SD 1.67 today, 1.68 after; rank correlation 0.9997.

| Rank | Player | Tm | On-ball plays per 75 | Total rPC/75 after | Today | Rank today |
|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | 24.7 | +8.12 | +8.09 | 1 |
| 2 | Tyrese Haliburton | IND | 24.2 | +5.70 | +5.67 | 2 |
| 3 | Shai Gilgeous-Alexander | OKC | 30.2 | +5.47 | +5.43 | 3 |
| 4 | Giannis Antetokounmpo | MIL | 24.0 | +4.81 | +4.78 | 4 |
| 5 | Darius Garland | CLE | 23.9 | +4.21 | +4.17 | 5 |
| 6 | Ty Jerome | CLE | 20.7 | +3.94 | +3.91 | 6 |
| 7 | Jalen Brunson | NYK | 27.4 | +3.72 | +3.69 | 7 |
| 8 | Tyus Jones | PHX | 15.2 | +3.30 | +3.27 | 8 |
| 9 | Damian Lillard | MIL | 25.1 | +3.26 | +3.23 | 9 |
| 10 | Chris Paul | SAS | 21.1 | +3.24 | +3.20 | 10 |
| 11 | Stephen Curry | GSW | 20.4 | +3.09 | +3.06 | 11 |
| 12 | Jimmy Butler III | GSW | 19.1 | +3.03 | +2.99 | 12 |
| 13 | Kevin Durant | PHX | 18.2 | +2.84 | +2.81 | 13 |
| 14 | Khris Middleton | WAS | 19.9 | +2.84 | +2.81 | 14 |
| 15 | Luka Dončić | LAL | 29.3 | +2.72 | +2.69 | 15 |
| 16 | Tre Jones | CHI | 15.4 | +2.70 | +2.68 | 16 |
| 17 | Collin Gillespie | PHX | 15.1 | +2.70 | +2.67 | 17 |
| 18 | Tyler Herro | MIA | 18.9 | +2.55 | +2.51 | 18 |
| 19 | Payton Pritchard | BOS | 12.7 | +2.53 | +2.51 | 20 |
| 20 | Daniel Gafford | DAL | 6.3 | +2.49 | +2.51 | 19 |

