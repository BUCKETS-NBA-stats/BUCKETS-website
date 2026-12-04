# Sense checks — low-volume baselines and off-ball groups

**Generated:** 2026-12-04 07:28 UTC  
**Script:** `scripts/analysis/volume_credit_checks.py`  
**Formula:** PC = n·(p − b), b = avg − s·(avg − HC)·(n − E)/n, E = expected plays for his position (`docs/volume_credit_examples.md`). Qualified = Poss ≥ 600. All seasons. A missing play-type row counts as zero plays, except when the player's expected plays are 20 or more and his unrecorded possessions could hold them: then it's probably a gap in NBA.com's data and is treated as unknown (no deduction).

## 1. Low volume

### 1a. How high does the baseline get?

Real rows only (n ≥ 10). "Beat it" = the player's points per play is above his baseline, i.e. positive PC for that play type.

| Play type | Credit per extra play | Rows under ½ of expected | Median b there | 95th pct b | Max b | Beat it (under ½) | Beat it (¾–1¼) |
|---|---|---|---|---|---|---|---|
| Spot-Up | 0.081 | 8% | 1.21 | 1.58 | 2.04 | 12% | 52% |
| Off-Screen | 0.044 | 16% | 1.09 | 1.23 | 1.54 | 34% | 48% |
| Handoff | 0.020 | 12% | 1.02 | 1.07 | 1.15 | 32% | 48% |
| Roll and Pop | 0.095 | 10% | 1.31 | 1.51 | 1.96 | 21% | 52% |
| Open Rim (cut) | 0.272 | 10% | 1.72 | 2.25 | 3.24 | 4% | 52% |
| Putbacks | 0.170 | 8% | 1.40 | 1.72 | 2.28 | 18% | 51% |
| Transition | 0.139 | 8% | 1.32 | 1.63 | 2.16 | 32% | 69% |

### 1b. The baseline gets extreme but the deduction is limited

Below expected volume, PC = n·(p − avg) − (credit per extra play)·(E − n). The volume deduction depends on the *missing* plays, not on n, so it can never exceed (credit per extra play) × E however few plays the player has. Volume part per qualified player-season, PC per 75 possessions:

| Play type | 1st pct | 10th | Median | 90th | 99th | Efficiency part SD (for scale) |
|---|---|---|---|---|---|---|
| Spot-Up | -0.23 | -0.12 | +0.00 | +0.14 | +0.28 | 0.59 |
| Off-Screen | -0.07 | -0.04 | -0.01 | +0.03 | +0.13 | 0.17 |
| Handoff | -0.03 | -0.01 | -0.00 | +0.01 | +0.03 | 0.18 |
| Roll and Pop | -0.18 | -0.07 | -0.01 | +0.07 | +0.23 | 0.26 |
| Open Rim (cut) | -0.41 | -0.19 | -0.02 | +0.23 | +0.56 | 0.24 |
| Putbacks | -0.25 | -0.09 | -0.02 | +0.11 | +0.32 | 0.21 |
| Transition | -0.40 | -0.23 | -0.04 | +0.21 | +0.53 | 0.44 |

### 1c. Volume deduction or credit by volume band, all seven play types

Mean volume part per play type (PC/75) for player-seasons in each band of n/E.

| Play type | under ¼ | ¼–½ | ½–¾ | ¾–1¼ | 1¼–2 | over 2 |
|---|---|---|---|---|---|---|
| Spot-Up | -0.15 | -0.14 | -0.10 | -0.00 | +0.13 | +0.24 |
| Off-Screen | -0.02 | -0.03 | -0.02 | -0.00 | +0.02 | +0.06 |
| Handoff | -0.01 | -0.01 | -0.01 | -0.00 | +0.01 | +0.02 |
| Roll and Pop | -0.02 | -0.10 | -0.07 | -0.00 | +0.09 | +0.07 |
| Open Rim (cut) | -0.15 | -0.21 | -0.13 | -0.00 | +0.17 | +0.31 |
| Putbacks | -0.06 | -0.14 | -0.07 | -0.00 | +0.08 | +0.15 |
| Transition | -0.28 | -0.25 | -0.17 | -0.01 | +0.22 | +0.48 |

### 1d. Is the volume deduction a role or noise?

Year-over-year correlation of the volume part, summed over the seven play types (PC/75, Poss ≥ 600 both seasons). A volume part that persists like a player trait is measuring a stable role; one that bounces would be noise.

| Part | Movers r | Stayers r |
|---|---|---|
| Volume part (seven play types) | 0.594 | 0.727 |
| — Spot-Up | 0.618 | 0.752 |
| — Off-Screen | 0.619 | 0.768 |
| — Handoff | 0.431 | 0.559 |
| — Roll and Pop | 0.409 | 0.639 |
| — Open Rim (cut) | 0.578 | 0.715 |
| — Putbacks | 0.672 | 0.735 |
| — Transition | 0.595 | 0.746 |

1349 mover pairs, 2434 stayer pairs.

### 1e. Biggest total volume deductions and credits (all seven play types, PC/75)

| Player | Season | Pos. | Volume part | Biggest pieces |
|---|---|---|---|---|
| Robert Sacre | 2014-15 | 5.00 | -1.03 | Open Rim (cut) -0.42, Transition -0.29, Putbacks -0.20 |
| Ekpe Udoh | 2013-14 | 4.83 | -0.99 | Open Rim (cut) -0.35, Transition -0.22, Putbacks -0.21 |
| Jericho Sims | 2023-24 | 5.00 | -0.95 | Open Rim (cut) -0.29, Roll and Pop -0.21, Transition -0.21 |
| Roy Hibbert | 2015-16 | 5.00 | -0.95 | Open Rim (cut) -0.45, Putbacks -0.18, Roll and Pop -0.16 |
| Andrew Bogut | 2016-17 | 5.00 | -0.93 | Open Rim (cut) -0.28, Transition -0.23, Roll and Pop -0.21 |
| Greg Stiemsma | 2013-14 | 4.93 | -0.93 | Transition -0.32, Putbacks -0.20, Roll and Pop -0.18 |
| Kendrick Perkins | 2013-14 | 5.00 | -0.92 | Roll and Pop -0.22, Open Rim (cut) -0.20, Putbacks -0.20 |
| Jericho Sims | 2021-22 | 4.88 | -0.89 | Transition -0.26, Open Rim (cut) -0.23, Spot-Up -0.15 |
| Nerlens Noel | 2021-22 | 5.00 | -0.87 | Transition -0.23, Roll and Pop -0.22, Open Rim (cut) -0.19 |
| Al Horford | 2022-23 | 4.92 | -0.84 | Open Rim (cut) -0.57, Putbacks -0.27, Roll and Pop -0.19 |
| Zion Williamson | 2019-20 | 4.08 | +1.38 | Open Rim (cut) +0.89, Putbacks +0.28, Transition +0.21 |
| Russell Westbrook | 2014-15 | 1.31 | +1.35 | Transition +1.32, Putbacks +0.13, Spot-Up -0.09 |
| Oscar Tshiebwe | 2025-26 | 4.80 | +1.27 | Open Rim (cut) +0.62, Transition +0.30, Putbacks +0.30 |
| Giannis Antetokounmpo | 2019-20 | 4.23 | +1.24 | Transition +0.97, Open Rim (cut) +0.14, Putbacks +0.13 |
| Russell Westbrook | 2013-14 | 1.28 | +1.14 | Transition +1.05, Open Rim (cut) +0.18, Spot-Up -0.12 |

### 1f. Lowest-volume real rows per play type (Poss ≥ 1500)

| Play type | Player | Season | n | E | p | b | PC | of which volume |
|---|---|---|---|---|---|---|---|---|
| Spot-Up | Ivica Zubac | 2024-25 | 10 | 121 | 1.028 | 2.04 | -10.1 | -9.5 |
| Spot-Up | Ed Davis | 2017-18 | 10 | 118 | 0.569 | 2.01 | -14.5 | -9.7 |
| Spot-Up | Rudy Gobert | 2019-20 | 10 | 101 | 0.970 | 1.70 | -7.3 | -6.6 |
| Off-Screen | Will Barton | 2017-18 | 13 | 106 | 1.158 | 1.54 | -4.9 | -6.4 |
| Off-Screen | Austin Rivers | 2016-17 | 11 | 85 | 0.249 | 1.31 | -11.7 | -3.5 |
| Off-Screen | Victor Oladipo | 2013-14 | 10 | 69 | 0.701 | 1.22 | -5.2 | -2.7 |
| Handoff | Ben Simmons | 2018-19 | 11 | 94 | 0.664 | 1.12 | -5.0 | -1.5 |
| Handoff | Ayo Dosunmu | 2022-23 | 10 | 68 | 1.170 | 1.15 | +0.2 | -1.2 |
| Handoff | Danny Green | 2018-19 | 12 | 81 | 0.839 | 1.08 | -2.9 | -1.3 |
| Roll and Pop | Kyle Anderson | 2020-21 | 10 | 87 | 1.026 | 1.96 | -9.3 | -7.9 |
| Roll and Pop | Tobias Harris | 2018-19 | 16 | 112 | 1.650 | 1.75 | -1.7 | -9.8 |
| Roll and Pop | Harrison Barnes | 2022-23 | 11 | 74 | 0.882 | 1.84 | -10.5 | -7.1 |
| Open Rim (cut) | Channing Frye | 2014-15 | 10 | 89 | 0.931 | 3.24 | -23.0 | -20.2 |
| Open Rim (cut) | Quincy Acy | 2017-18 | 10 | 66 | 1.398 | 2.88 | -14.8 | -15.8 |
| Open Rim (cut) | Channing Frye | 2013-14 | 19 | 124 | 1.435 | 2.72 | -24.5 | -28.1 |
| Putbacks | Brook Lopez | 2018-19 | 18 | 153 | 0.787 | 2.28 | -26.8 | -20.8 |
| Putbacks | Kevin Durant | 2024-25 | 11 | 73 | 1.575 | 1.97 | -4.4 | -9.1 |
| Putbacks | Dirk Nowitzki | 2017-18 | 16 | 106 | 1.589 | 2.21 | -9.9 | -17.0 |
| Transition | P.J. Tucker | 2020-21 | 14 | 101 | 0.573 | 1.86 | -18.6 | -10.7 |
| Transition | P.J. Tucker | 2022-23 | 27 | 178 | 0.753 | 1.81 | -29.1 | -18.5 |
| Transition | Bismack Biyombo | 2013-14 | 10 | 63 | 1.508 | 2.16 | -6.5 | -10.3 |

## 2. Off-ball groups

Volume compared with expected and credited per group (space = spot-up + off-screen, partner = roll/pop + handoff, crash = cut + putbacks; transition alone). Efficiency is still judged per play type against its own average. Group expected plays = sum of the members' expected plays.

### 2a. Fitted player share on group volume

| Group | Members' shares | Members' play-weighted average | Method 2 single share (90% range) | Cov. ratio between / in-season | Dispersion | Method 3 | Curve beats a single share? (AIC gain) |
|---|---|---|---|---|---|---|---|
| Space (spot-up + off-screen) | Spot-Up 0.79, Off-Screen 0.65 | 0.76 | 0.80 (0.73–0.85) | 0.83 / 0.73 | 0.86 | 0.82 | -3.8 |
| Partner (roll/pop + handoff) | Roll and Pop 0.53, Handoff 0.57 | 0.54 | 0.56 (0.50–0.62) | 0.64 / 0.44 | 0.77 | 0.53 | -6.0 |
| Crash (cut + putbacks) | Open Rim (cut) 0.75, Putbacks 0.90 | 0.81 | 0.85 (0.78–0.93) | 0.89 / 0.87 | 0.92 | 1.00 | -6.0 |

### 2b. Credit per extra play, latest season

2024-25. Per type: s·(avg − HC). Per group: s_G·(avg_G − HC).

| Group | Per type | Group |
|---|---|---|
| Space (spot-up + off-screen) | Spot-Up 0.086, Off-Screen 0.038 | 0.081 |
| Partner (roll/pop + handoff) | Roll and Pop 0.085, Handoff 0.015 | 0.055 |
| Crash (cut + putbacks) | Open Rim (cut) 0.272, Putbacks 0.147 | 0.235 |

### 2c. Per type vs grouped: effect on Total PC/75 (qualified)

| Comparison | Mean |Δ| | 90th pct |Δ| | Max |Δ| |
|---|---|---|---|
| Current → per type | 0.42 | 0.67 | 1.50 |
| Current → grouped | 0.42 | 0.68 | 1.39 |
| Per type → grouped | 0.05 | 0.09 | 0.33 |

**Who moves most between per type and grouped** (PC/75; the volume part, grouped minus per type):

| Player | Season | Pos. | Per type | Grouped | Δ | Where |
|---|---|---|---|---|---|---|
| Mike Muscala | 2019-20 | 4.92 | -1.41 | -1.64 | -0.23 | partner -0.09, crash -0.12 |
| Joel Embiid | 2022-23 | 5.00 | 4.08 | 3.87 | -0.21 | partner -0.15 |
| Tristan Vukcevic | 2024-25 | 4.85 | -1.40 | -1.61 | -0.20 | partner -0.10, crash -0.08 |
| Nikola Vučević | 2021-22 | 5.00 | -2.18 | -2.39 | -0.20 | partner -0.16 |
| Myles Turner | 2018-19 | 5.00 | -2.06 | -2.25 | -0.19 | partner -0.09, crash -0.09 |
| Tristan Vukcevic | 2025-26 | 5.00 | -1.64 | -1.83 | -0.19 | partner -0.10, crash -0.08 |
| Mitchell Robinson | 2023-24 | 5.00 | -3.80 | -3.47 | +0.33 | partner +0.09, crash +0.24 |
| Andre Drummond | 2023-24 | 5.00 | -3.12 | -2.81 | +0.31 | crash +0.28 |
| Enes Freedom | 2019-20 | 5.00 | -0.75 | -0.45 | +0.30 | partner +0.06, crash +0.25 |
| Steven Adams | 2024-25 | 5.00 | -4.16 | -3.89 | +0.27 | crash +0.23 |
| Doug McDermott | 2019-20 | 3.92 | 1.13 | 1.40 | +0.27 | space +0.12, partner +0.20 |
| Enes Freedom | 2021-22 | 5.00 | -3.38 | -3.12 | +0.26 | crash +0.21 |

### 2d. Low volume under grouping

All qualified player-seasons with play-type data, zero rows included. Per type counts each member play type separately; grouped counts the group once. Baselines among rows with 10+ plays.

| Group | Per type: under ½ of expected | Grouped: under ½ of expected | Per type: 95th pct b there | Grouped: 95th pct b there |
|---|---|---|---|---|
| Space (spot-up + off-screen) | 32% | 14% | 1.45 | 1.55 |
| Partner (roll/pop + handoff) | 48% | 20% | 1.42 | 1.32 |
| Crash (cut + putbacks) | 29% | 25% | 2.15 | 2.29 |

### 2e. Year-over-year stability, Total PC/75

| Version | Movers r | Stayers r |
|---|---|---|
| Current | 0.6150 | 0.7600 |
| Per type | 0.5950 | 0.7527 |
| Grouped | 0.5961 | 0.7545 |

