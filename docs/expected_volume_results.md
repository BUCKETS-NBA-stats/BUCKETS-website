# Expected volume by position — results

**Generated:** 2026-12-03 16:27 UTC  
**Script:** `scripts/analysis/expected_volume_by_position.py`  
**Plan step:** 3 of `docs/2026-12-03_baseline_refinement_plan.md`  
**Data:** 5263 player-seasons with Poss ≥ 600, 2013-14 to 2025-26, regular season. Position index from Basketball-Reference (`bbref_positions.parquet`, combined row for traded players).

**Volume** = plays per 100 of the player's offensive possessions. Off-ball and putbacks use scoring plays; transition uses scoring + playmaking plays (`total_plays`), the quantity today's transition baseline applies to. **Ratio** = volume ÷ that season's league rate, so 1.0 = league-average volume. **Expected volume** = fitted ratio at the player's position index × season league rate.

![Expected volume by position](../scripts/analysis/expected_volume_figures/expected_volume_by_position.png)

## Fitted ratio by position

| Play type | 1.0 (PG) | 2.0 | 3.0 | 4.0 | 5.0 (C) | Peak at | R² (position alone) | Early vs late: max gap |
|---|---|---|---|---|---|---|---|---|
| Spot-Up | 0.90 | 1.11 | 1.30 | 1.18 | 0.46 | 3.25 | 0.29 | 0.04 |
| Off-Screen | 0.66 | 1.70 | 1.48 | 0.75 | 0.24 | 2.25 | 0.16 | 0.34 |
| Handoff | 1.36 | 1.74 | 1.27 | 0.51 | 0.05 | 1.85 | 0.36 | 0.35 |
| Roll and Pop | 0.09 | 0.03 | 0.35 | 1.41 | 3.52 | 5.00 | 0.71 | 0.51 |
| Open Rim (cut) | 0.29 | 0.54 | 0.72 | 1.22 | 2.45 | 5.00 | 0.54 | 0.12 |
| Putbacks | 0.22 | 0.41 | 0.61 | 1.25 | 2.78 | 5.00 | 0.58 | 0.20 |
| Transition | 1.46 | 1.17 | 1.05 | 0.90 | 0.48 | 1.00 | 0.34 | 0.16 |

R² is the share of the (possession-weighted) variation in volume ratio explained by position alone. Early vs late gap is the largest difference, anywhere from 1 to 5, between curves fitted on 2013-14 to 2018-19 and on 2019-20 onward; small gaps mean pooling with the season scaling is fine.

## Team-style test

Does the player's team's own rate for the play type (leave-one-out, relative to league) explain the variation position doesn't? Non-traded players only. Model: ratio = fit(position) × (a + b × team rate).

| Play type | R² position only | R² position + team | Team coefficient b |
|---|---|---|---|
| Spot-Up | 0.30 | 0.30 | 0.03 |
| Off-Screen | 0.16 | 0.16 | 0.01 |
| Handoff | 0.37 | 0.40 | 0.40 |
| Roll and Pop | 0.71 | 0.72 | -0.16 |
| Open Rim (cut) | 0.54 | 0.54 | 0.02 |
| Putbacks | 0.59 | 0.59 | -0.05 |
| Transition | 0.34 | 0.35 | 0.14 |

## Players furthest above expected (plays per 100 possessions)

**Spot-Up** (league rate 2024-25: 4.65 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Pero Antic | 2013-14 | 5.00 | 9.14 | 1.83 | +7.31 |
| Marreese Speights | 2017-18 | 4.93 | 9.51 | 2.25 | +7.25 |
| Mike Muscala | 2020-21 | 5.00 | 8.91 | 2.23 | +6.68 |
| Jaren Jackson Jr. | 2023-24 | 4.98 | 8.61 | 2.00 | +6.62 |
| Channing Frye | 2016-17 | 5.00 | 8.52 | 1.92 | +6.61 |
| Luke Babbitt | 2013-14 | 3.95 | 11.36 | 4.78 | +6.58 |
| Jay Huff | 2024-25 | 4.96 | 8.95 | 2.36 | +6.58 |
| Frank Kaminsky | 2018-19 | 5.00 | 8.44 | 1.93 | +6.51 |
| Charlie Villanueva | 2014-15 | 4.40 | 10.58 | 4.07 | +6.50 |
| Quinten Post | 2024-25 | 4.98 | 8.64 | 2.22 | +6.41 |

**Off-Screen** (league rate 2024-25: 0.72 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Klay Thompson | 2018-19 | 2.08 | 9.55 | 1.70 | +7.85 |
| Klay Thompson | 2021-22 | 2.53 | 9.02 | 1.33 | +7.68 |
| Klay Thompson | 2023-24 | 2.82 | 8.67 | 1.11 | +7.56 |
| JJ Redick | 2015-16 | 1.96 | 9.25 | 1.87 | +7.37 |
| Klay Thompson | 2016-17 | 2.25 | 9.14 | 1.97 | +7.17 |
| Klay Thompson | 2022-23 | 2.77 | 8.22 | 1.25 | +6.97 |
| Klay Thompson | 2015-16 | 2.20 | 8.73 | 1.92 | +6.80 |
| Klay Thompson | 2017-18 | 1.98 | 8.48 | 1.89 | +6.58 |
| JJ Redick | 2014-15 | 2.04 | 7.55 | 1.80 | +5.75 |
| Stephen Curry | 2018-19 | 1.02 | 6.42 | 0.69 | +5.73 |

**Handoff** (league rate 2024-25: 0.99 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| JJ Redick | 2018-19 | 2.04 | 7.49 | 1.79 | +5.70 |
| Avery Bradley | 2017-18 | 2.01 | 7.22 | 1.69 | +5.53 |
| Cam Thomas | 2024-25 | 2.13 | 6.71 | 1.70 | +5.01 |
| Wayne Ellington | 2017-18 | 2.08 | 6.44 | 1.68 | +4.76 |
| Michael Porter Jr. | 2025-26 | 3.18 | 5.51 | 0.98 | +4.53 |
| Gary Harris | 2018-19 | 2.05 | 5.95 | 1.79 | +4.17 |
| Doug McDermott | 2020-21 | 3.85 | 4.59 | 0.62 | +3.98 |
| Doug McDermott | 2019-20 | 3.92 | 4.39 | 0.57 | +3.82 |
| JJ Redick | 2017-18 | 2.00 | 5.48 | 1.69 | +3.79 |
| Kevin Huerter | 2023-24 | 2.29 | 5.19 | 1.62 | +3.57 |

**Roll and Pop** (league rate 2024-25: 1.16 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Domantas Sabonis | 2017-18 | 4.81 | 10.20 | 4.01 | +6.19 |
| Nikola Vučević | 2023-24 | 4.92 | 9.86 | 3.75 | +6.11 |
| Joel Embiid | 2022-23 | 5.00 | 9.36 | 3.87 | +5.49 |
| LaMarcus Aldridge | 2020-21 | 4.98 | 9.31 | 4.09 | +5.21 |
| Nikola Vučević | 2021-22 | 5.00 | 9.42 | 4.22 | +5.20 |
| Anthony Davis | 2016-17 | 4.64 | 8.65 | 3.62 | +5.03 |
| Joel Embiid | 2024-25 | 5.00 | 9.11 | 4.08 | +5.02 |
| Jason Smith | 2015-16 | 4.96 | 9.96 | 4.94 | +5.02 |
| Domantas Sabonis | 2019-20 | 4.47 | 7.76 | 2.78 | +4.98 |
| Tristan Vukcevic | 2024-25 | 4.85 | 8.47 | 3.63 | +4.83 |

**Open Rim (cut)** (league rate 2024-25: 1.37 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Gary Payton II | 2025-26 | 2.06 | 5.59 | 0.74 | +4.85 |
| Jarrett Allen | 2023-24 | 4.99 | 7.28 | 2.90 | +4.37 |
| Zion Williamson | 2019-20 | 4.08 | 6.14 | 1.77 | +4.37 |
| Omri Casspi | 2017-18 | 3.21 | 5.28 | 1.15 | +4.14 |
| Gary Payton II | 2024-25 | 1.78 | 4.75 | 0.70 | +4.06 |
| Trayce Jackson-Davis | 2023-24 | 4.79 | 6.53 | 2.51 | +4.02 |
| Gary Payton II | 2023-24 | 2.07 | 4.65 | 0.66 | +3.99 |
| Amen Thompson | 2025-26 | 1.18 | 4.44 | 0.48 | +3.96 |
| Bruce Brown | 2020-21 | 1.69 | 4.61 | 0.68 | +3.93 |
| Evan Mobley | 2023-24 | 4.46 | 5.91 | 1.99 | +3.92 |

**Putbacks** (league rate 2024-25: 1.02 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Andre Drummond | 2023-24 | 5.00 | 8.04 | 2.67 | +5.37 |
| Andre Drummond | 2014-15 | 5.00 | 7.98 | 3.34 | +4.64 |
| Moses Brown | 2020-21 | 5.00 | 7.33 | 2.71 | +4.62 |
| Day'Ron Sharpe | 2021-22 | 4.89 | 7.02 | 2.67 | +4.35 |
| Enes Freedom | 2019-20 | 5.00 | 7.08 | 2.84 | +4.23 |
| Enes Freedom | 2020-21 | 4.98 | 6.77 | 2.66 | +4.10 |
| Kenneth Faried | 2017-18 | 3.98 | 5.24 | 1.22 | +4.02 |
| Andre Drummond | 2018-19 | 5.00 | 6.80 | 2.96 | +3.85 |
| Andre Drummond | 2013-14 | 5.00 | 7.18 | 3.34 | +3.84 |
| Mitchell Robinson | 2023-24 | 5.00 | 6.36 | 2.67 | +3.69 |

**Transition** (league rate 2024-25: 5.42 per 100)

| Player | Season | Pos. index | Actual | Expected | Excess |
|---|---|---|---|---|---|
| Giannis Antetokounmpo | 2022-23 | 4.41 | 15.03 | 3.96 | +11.07 |
| Giannis Antetokounmpo | 2019-20 | 4.23 | 14.19 | 3.91 | +10.29 |
| Giannis Antetokounmpo | 2021-22 | 4.33 | 13.80 | 3.89 | +9.91 |
| Russell Westbrook | 2014-15 | 1.31 | 15.75 | 5.99 | +9.77 |
| Giannis Antetokounmpo | 2025-26 | 4.20 | 13.85 | 4.44 | +9.41 |
| Giannis Antetokounmpo | 2020-21 | 4.10 | 12.65 | 4.08 | +8.57 |
| Giannis Antetokounmpo | 2023-24 | 4.41 | 11.72 | 3.37 | +8.35 |
| Giannis Antetokounmpo | 2018-19 | 4.27 | 12.05 | 3.85 | +8.21 |
| Russell Westbrook | 2016-17 | 1.09 | 13.87 | 6.20 | +7.67 |
| LeBron James | 2022-23 | 4.06 | 12.02 | 4.54 | +7.48 |

## League rates by season (plays per 100 possessions)

| Season | Max GP | Spot-Up | Off-Screen | Handoff | Roll and Pop | Open Rim (cut) | Putbacks | Transition | TR_AVG_PLAYS (today's threshold) |
|---|---|---|---|---|---|---|---|---|---|
| 2013-14 | 83 | 3.99 | 1.05 | 0.60 | 1.40 | 1.62 | 1.20 | 4.42 | 2.82 |
| 2014-15 | 83 | 4.16 | 1.05 | 0.74 | 1.44 | 1.60 | 1.20 | 4.48 | 2.86 |
| 2015-16 | 82 | 4.10 | 1.11 | 0.82 | 1.45 | 1.61 | 1.12 | 4.41 | 2.78 |
| 2016-17 | 82 | 4.17 | 1.14 | 0.83 | 1.38 | 1.51 | 1.07 | 4.37 | 2.77 |
| 2017-18 | 82 | 4.18 | 1.12 | 0.97 | 1.33 | 1.46 | 0.99 | 4.54 | 2.98 |
| 2018-19 | 82 | 4.20 | 0.99 | 1.03 | 1.22 | 1.45 | 1.06 | 4.71 | 3.10 |
| 2019-20 | 74 | 4.44 | 0.96 | 1.01 | 1.23 | 1.38 | 1.02 | 4.70 | 3.15 |
| 2020-21 | 72 | 4.85 | 0.80 | 1.00 | 1.18 | 1.39 | 0.98 | 4.69 | 3.10 |
| 2021-22 | 82 | 5.09 | 0.79 | 0.98 | 1.20 | 1.44 | 1.05 | 4.88 | 3.15 |
| 2022-23 | 83 | 5.02 | 0.78 | 0.95 | 1.10 | 1.43 | 1.07 | 5.15 | 3.39 |
| 2023-24 | 84 | 4.20 | 0.70 | 0.97 | 1.13 | 1.19 | 0.96 | 4.39 | 3.36 |
| 2024-25 | 82 | 4.65 | 0.72 | 0.99 | 1.16 | 1.37 | 1.02 | 5.42 | 3.63 |
| 2025-26 | 82 | 4.77 | 0.72 | 0.87 | 1.02 | 1.34 | 1.00 | 5.29 | 3.54 |

Note on today's transition rule: `TR_AVG_PLAYS` is an unweighted mean of transition *scoring* plays per 100, but it is compared with *scoring + playmaking* plays per 100 (`transition_poss_per_100`). The threshold is therefore lower than a like-for-like league average, so more of each player's transition volume is judged against half court than intended. The new method replaces this rule.

## Fit coefficients (ratio = c3·x³ + c2·x² + c1·x + c0, x = position index)

| Play type | c3 | c2 | c1 | c0 |
|---|---|---|---|---|
| Spot-Up | -0.048879 | 0.285619 | -0.308358 | 0.970287 |
| Off-Screen | 0.122627 | -1.361516 | 4.262914 | -2.365345 |
| Handoff | 0.096559 | -1.008324 | 2.728560 | -0.452151 |
| Roll and Pop | 0.055934 | -0.139031 | -0.042363 | 0.220409 |
| Open Rim (cut) | 0.067676 | -0.447100 | 1.124679 | -0.458188 |
| Putbacks | 0.073378 | -0.438675 | 0.997558 | -0.415029 |
| Transition | -0.035677 | 0.299962 | -0.937901 | 2.131304 |
