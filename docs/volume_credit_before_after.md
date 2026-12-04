# Volume credit — before and after

**Generated:** 2026-12-04 15:07 UTC  
**Script:** `scripts/analysis/volume_credit_before_after.py`  
**Compared:** the shipped master CSV (before) and the rebuilt one (after), 2013-14 to 2026-27, regular season. Qualified = Poss ≥ 600. 2026-27 is in progress.

Off-ball play types, putbacks and transition now use the volume credit in `docs/calculation_spec.md` (Phases 1 and 4). On-ball numbers and floor raising are unchanged.

## 1. League totals, per 100 team possessions

Change in each category's total PC across all players, divided by team possessions (season possessions ÷ 5).

| Season | Crash (cut + putbacks) | Transition | Space (spot-up + off-screen) | Partner (roll/pop + handoff) | All off-ball | Total |
|---|---|---|---|---|---|---|
| 2013-14 | -1.18 | -2.41 | -0.00 | +0.00 | -1.18 | -3.60 |
| 2014-15 | -1.35 | -2.26 | -0.00 | +0.00 | -1.35 | -3.60 |
| 2015-16 | -1.11 | -2.01 | +0.00 | +0.00 | -1.11 | -3.12 |
| 2016-17 | -1.02 | -1.68 | -0.00 | +0.00 | -1.02 | -2.70 |
| 2017-18 | -1.05 | -1.50 | -0.00 | -0.00 | -1.05 | -2.55 |
| 2018-19 | -0.92 | -1.44 | -0.00 | +0.00 | -0.92 | -2.36 |
| 2019-20 | -0.92 | -1.52 | +0.00 | +0.00 | -0.92 | -2.44 |
| 2020-21 | -0.95 | -1.48 | -0.00 | +0.00 | -0.95 | -2.43 |
| 2021-22 | -1.01 | -1.71 | +0.00 | -0.00 | -1.01 | -2.72 |
| 2022-23 | -1.01 | -1.59 | -0.00 | -0.00 | -1.01 | -2.60 |
| 2023-24 | -0.86 | -1.45 | +0.00 | +0.00 | -0.86 | -2.31 |
| 2024-25 | -0.84 | -1.65 | +0.00 | -0.00 | -0.84 | -2.48 |
| 2025-26 | -0.93 | -1.68 | +0.00 | +0.00 | -0.93 | -2.61 |
| 2026-27 | -0.73 | -1.71 | +0.00 | +0.00 | -0.73 | -2.44 |

Space and partner are close to zero by design: the volume part adds to zero for each play type. Crash and transition drop because putbacks and transition are now judged against their own league average.

## 2. Size of the change, qualified players, Total PC/75

Mean |change| 0.42, 90th percentile 0.67, largest 1.50. 32% of qualified player-seasons move by 0.5 or more. For scale, the spread (SD) of Total PC/75 among qualified players is 1.96.

Of each season's top 50 by Total PC/75, an average of 5.9 move more than 5 places and 3.0 leave the top 50.

## 3. Biggest movers, Total PC/75 (qualified)

**All seasons: biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| Mitchell Robinson | 2023-24 | NYK | -2.30 | -3.80 | -1.50 |
| Dewayne Dedmon | 2014-15 | ORL | -2.68 | -4.09 | -1.41 |
| Robert Sacre | 2014-15 | LAL | -1.72 | -3.09 | -1.37 |
| Andrew Bynum | 2013-14 | IND | -2.40 | -3.75 | -1.34 |
| Steven Adams | 2013-14 | OKC | -2.99 | -4.31 | -1.33 |
| Furkan Aldemir | 2014-15 | PHI | -1.52 | -2.82 | -1.30 |
| Andrew Bogut | 2016-17 | CLE | -3.86 | -5.14 | -1.28 |
| Nikola Pekovic | 2014-15 | MIN | +0.33 | -0.93 | -1.26 |
| Bismack Biyombo | 2014-15 | CHA | -1.83 | -3.09 | -1.25 |
| Enes Freedom | 2021-22 | BOS | -2.16 | -3.38 | -1.22 |
| Roy Hibbert | 2015-16 | LAL | -1.82 | -3.04 | -1.22 |
| Kendrick Perkins | 2013-14 | OKC | -4.37 | -5.58 | -1.21 |
| Evan Mobley | 2023-24 | CLE | -0.21 | +0.46 | +0.68 |
| Gary Payton II | 2025-26 | GSW | +0.06 | +0.72 | +0.66 |
| Gary Payton II | 2024-25 | GSW | +0.49 | +0.99 | +0.50 |
| Zion Williamson | 2019-20 | NOP | +0.56 | +1.05 | +0.49 |
| Zach Collins | 2023-24 | SAS | -1.96 | -1.51 | +0.44 |
| Thanasis Antetokounmpo | 2021-22 | MIL | -1.59 | -1.15 | +0.44 |
| Johnny O'Bryant III | 2014-15 | MIL | -6.93 | -6.52 | +0.41 |
| Day'Ron Sharpe | 2023-24 | BKN | -2.75 | -2.39 | +0.37 |
| Gary Payton II | 2023-24 | GSW | -0.80 | -0.44 | +0.36 |
| Moritz Wagner | 2020-21 | ORL | -1.43 | -1.08 | +0.35 |
| Omri Casspi | 2017-18 | GSW | -0.60 | -0.25 | +0.35 |
| Bruce Brown | 2020-21 | BKN | -0.87 | -0.52 | +0.35 |

**2025-26: biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| Mitchell Robinson | 2025-26 | NYK | +0.01 | -1.15 | -1.16 |
| Steven Adams | 2025-26 | HOU | -3.31 | -4.32 | -1.01 |
| Adem Bona | 2025-26 | PHI | -2.07 | -3.01 | -0.94 |
| Andre Drummond | 2025-26 | PHI | -2.94 | -3.83 | -0.88 |
| Kyshawn George | 2025-26 | WAS | +0.14 | -0.74 | -0.88 |
| Jayson Tatum | 2025-26 | BOS | +1.81 | +0.94 | -0.87 |
| Dwight Powell | 2025-26 | DAL | -1.07 | -1.92 | -0.85 |
| Yves Missi | 2025-26 | NOP | -2.07 | -2.90 | -0.84 |
| Derik Queen | 2025-26 | NOP | -0.78 | -1.57 | -0.79 |
| Sharife Cooper | 2025-26 | WAS | +1.98 | +1.20 | -0.78 |
| Gary Payton II | 2025-26 | GSW | +0.06 | +0.72 | +0.66 |
| Oscar Tshiebwe | 2025-26 | UTA | +1.14 | +1.47 | +0.34 |
| Jarrett Allen | 2025-26 | CLE | +0.37 | +0.67 | +0.30 |
| Jahmai Mashack | 2025-26 | MEM | -2.45 | -2.22 | +0.23 |
| Leonard Miller | 2025-26 | CHI | -0.12 | +0.08 | +0.20 |
| Precious Achiuwa | 2025-26 | SAC | -1.06 | -0.87 | +0.20 |
| Rayan Rupert | 2025-26 | MEM | -1.82 | -1.65 | +0.17 |
| Michael Porter Jr. | 2025-26 | BKN | +0.53 | +0.69 | +0.16 |
| Ethan Thompson | 2025-26 | IND | -1.16 | -1.00 | +0.16 |
| Amen Thompson | 2025-26 | HOU | +1.32 | +1.45 | +0.14 |

## 4. Biggest movers by category, PC/g (qualified, all seasons)

**Crash (cut + putbacks): biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| Joel Embiid | 2023-24 | PHI | +0.71 | -0.39 | -1.10 |
| DeMarcus Cousins | 2014-15 | SAC | +0.69 | -0.25 | -0.94 |
| DeMarcus Cousins | 2017-18 | NOP | +0.89 | -0.02 | -0.91 |
| Karl-Anthony Towns | 2019-20 | MIN | +1.43 | +0.60 | -0.83 |
| Karl-Anthony Towns | 2018-19 | MIN | +0.91 | +0.10 | -0.81 |
| Marc Gasol | 2016-17 | MEM | +0.12 | -0.67 | -0.79 |
| Brook Lopez | 2018-19 | MIL | +0.06 | -0.73 | -0.79 |
| Al Horford | 2022-23 | BOS | -0.01 | -0.80 | -0.79 |
| Al Horford | 2020-21 | BOS | +0.20 | -0.58 | -0.78 |
| Joel Embiid | 2021-22 | PHI | +0.49 | -0.29 | -0.78 |
| Amen Thompson | 2026-27 | HOU | +0.39 | +1.20 | +0.80 |
| Amen Thompson | 2025-26 | HOU | +0.43 | +1.17 | +0.74 |
| Ben Simmons | 2018-19 | PHI | +0.37 | +0.93 | +0.56 |
| Zion Williamson | 2019-20 | NOP | +0.92 | +1.46 | +0.54 |
| Ben Simmons | 2019-20 | PHI | +0.42 | +0.91 | +0.49 |
| Evan Mobley | 2023-24 | CLE | +0.97 | +1.45 | +0.47 |
| Tony Allen | 2016-17 | MEM | -0.58 | -0.16 | +0.43 |
| Bruce Brown | 2020-21 | BKN | -0.01 | +0.41 | +0.42 |
| Tony Allen | 2014-15 | MEM | -0.07 | +0.34 | +0.41 |
| Ben Simmons | 2022-23 | BKN | -0.17 | +0.22 | +0.40 |

**Transition: biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| Russell Westbrook | 2014-15 | OKC | +2.80 | +1.97 | -0.83 |
| John Wall | 2013-14 | WAS | +1.90 | +1.09 | -0.81 |
| Stephen Curry | 2013-14 | GSW | +1.58 | +0.81 | -0.77 |
| John Wall | 2014-15 | WAS | +2.30 | +1.53 | -0.77 |
| Russell Westbrook | 2015-16 | OKC | +2.73 | +2.00 | -0.73 |
| Ty Lawson | 2013-14 | DEN | +1.27 | +0.55 | -0.72 |
| Russell Westbrook | 2013-14 | OKC | +2.16 | +1.44 | -0.72 |
| Brandon Jennings | 2013-14 | DET | +1.15 | +0.43 | -0.72 |
| John Wall | 2015-16 | WAS | +1.94 | +1.23 | -0.71 |
| Ty Lawson | 2014-15 | DEN | +1.63 | +0.93 | -0.70 |
| Kristaps Porzingis | 2025-26 | GSW | -0.04 | +0.09 | +0.13 |
| Leonard Miller | 2025-26 | CHI | +0.24 | +0.34 | +0.09 |
| Jakob Poeltl | 2023-24 | TOR | +0.38 | +0.46 | +0.09 |
| Nikola Jokic | 2026-27 | DEN | +0.15 | +0.24 | +0.09 |
| Kai Jones | 2024-25 | DAL | +0.09 | +0.17 | +0.08 |
| John Konchar | 2025-26 | UTA | -0.04 | +0.04 | +0.08 |
| Brook Lopez | 2023-24 | MIL | +0.29 | +0.37 | +0.08 |
| Jarrett Allen | 2026-27 | CLE | +0.13 | +0.21 | +0.08 |
| Andre Drummond | 2013-14 | DET | +0.22 | +0.29 | +0.07 |
| Nicolas Batum | 2023-24 | PHI | -0.05 | +0.02 | +0.07 |

**Space (spot-up + off-screen): biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| Ausar Thompson | 2026-27 | DET | -0.61 | -0.94 | -0.34 |
| Amen Thompson | 2026-27 | HOU | -0.02 | -0.34 | -0.32 |
| Zion Williamson | 2026-27 | NOP | +0.36 | +0.08 | -0.28 |
| James Harden | 2020-21 | BKN | +0.27 | -0.01 | -0.28 |
| LeBron James | 2017-18 | CLE | +0.19 | -0.08 | -0.27 |
| LeBron James | 2016-17 | CLE | +0.03 | -0.24 | -0.27 |
| Amen Thompson | 2024-25 | HOU | -0.34 | -0.60 | -0.26 |
| LeBron James | 2014-15 | CLE | +0.31 | +0.05 | -0.26 |
| Trae Young | 2023-24 | ATL | +0.20 | -0.06 | -0.25 |
| James Harden | 2017-18 | HOU | +0.12 | -0.13 | -0.25 |
| Chris Bosh | 2013-14 | MIA | +0.62 | +1.00 | +0.38 |
| DeMarcus Cousins | 2017-18 | NOP | -0.09 | +0.28 | +0.37 |
| Jaren Jackson Jr. | 2023-24 | MEM | -0.40 | -0.07 | +0.33 |
| Kristaps Porzingis | 2019-20 | DAL | -0.59 | -0.27 | +0.31 |
| Bam Adebayo | 2025-26 | MIA | -0.13 | +0.17 | +0.30 |
| Jaren Jackson Jr. | 2024-25 | MEM | +0.13 | +0.42 | +0.29 |
| Andrea Bargnani | 2013-14 | NYK | -0.36 | -0.07 | +0.29 |
| Kristaps Porzingis | 2020-21 | DAL | +0.36 | +0.64 | +0.27 |
| Chris Bosh | 2014-15 | MIA | +0.22 | +0.49 | +0.27 |
| Brook Lopez | 2016-17 | BKN | -0.06 | +0.21 | +0.27 |

**Partner (roll/pop + handoff): biggest drops, then biggest gains**

| Player | Season | Team | Before | After | Change |
|---|---|---|---|---|---|
| DeAndre Jordan | 2013-14 | LAC | +0.23 | +0.05 | -0.19 |
| Dwight Howard | 2015-16 | HOU | +0.12 | -0.05 | -0.17 |
| Steven Adams | 2021-22 | MEM | +0.03 | -0.14 | -0.16 |
| Andre Drummond | 2013-14 | DET | +0.37 | +0.21 | -0.16 |
| Mitchell Robinson | 2022-23 | NYK | +0.35 | +0.19 | -0.16 |
| Danny Wolf | 2026-27 | BKN | +0.16 | -0.00 | -0.16 |
| Al Horford | 2022-23 | BOS | -0.01 | -0.16 | -0.16 |
| Mitchell Robinson | 2023-24 | NYK | +0.10 | -0.06 | -0.16 |
| DeAndre Jordan | 2014-15 | LAC | +0.50 | +0.35 | -0.15 |
| Dwight Howard | 2013-14 | HOU | +0.36 | +0.21 | -0.15 |
| Nikola Vucevic | 2023-24 | CHI | -0.31 | +0.13 | +0.44 |
| Joel Embiid | 2022-23 | PHI | +0.53 | +0.94 | +0.41 |
| Nikola Vucevic | 2021-22 | CHI | -1.20 | -0.81 | +0.38 |
| Domantas Sabonis | 2019-20 | IND | -0.05 | +0.34 | +0.38 |
| John Collins | 2019-20 | ATL | +0.91 | +1.24 | +0.33 |
| LaMarcus Aldridge | 2020-21 | BKN | -0.67 | -0.37 | +0.30 |
| Anthony Davis | 2016-17 | NOP | +0.73 | +1.03 | +0.30 |
| Alperen Sengun | 2023-24 | HOU | -0.06 | +0.22 | +0.28 |
| Domantas Sabonis | 2017-18 | IND | -0.42 | -0.14 | +0.28 |
| Nikola Vucevic | 2020-21 | CHI | -0.22 | +0.05 | +0.27 |

