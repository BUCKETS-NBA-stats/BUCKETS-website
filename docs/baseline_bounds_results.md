# Two-ends test — results

**Generated:** 2026-12-03 21:44 UTC  
**Script:** `scripts/analysis/baseline_bounds_test.py`  
**Plan step:** 4 of `docs/2026-12-03_baseline_refinement_plan.md`  
**Data:** 2013-14 to 2025-26 regular season. Metrics use 5088 player-seasons with Poss ≥ 600; league totals use every player. 175 qualified player-seasons have no NBA.com play-type data at all (the source omits them) and a blank Total PC in the shipped CSVs; they are excluded. PC is `Total PC (floor raising adj.)`, per game and per 75 possessions.  
**Pipeline rerun check:** max difference vs the shipped season CSVs = 0.0000 PC/g.

**Variants.** A = current. B = every play at the play type's own league average (s = 0). C = plays up to the position-expected volume at the own average, plays above at half-court PPP (step rule). Any sliding curve lands between B and C, so **B → C is the most a curve can move a number.** For off-ball play types A = B (the half-court floor never binds there). For putbacks, A charges every play at half-court PPP, so A is the s = 1 end and sits beyond C. For transition, A is today's step at league-average volume; C moves the step to position-expected volume.

## Baselines by season

Half-court PPP and each play type's own average (points per scoring play; transition per play).

| Season | Half court | Spot-Up | Off-Screen | Handoff | Roll and Pop | Open Rim (cut) | Putbacks | Transition |
|---|---|---|---|---|---|---|---|---|
| 2013-14 | 0.887 | 1.009 | 0.956 | 0.938 | 1.035 | 1.243 | 1.084 | 1.129 |
| 2014-15 | 0.879 | 1.004 | 0.946 | 0.932 | 1.008 | 1.220 | 1.103 | 1.107 |
| 2015-16 | 0.898 | 1.004 | 0.986 | 0.932 | 1.051 | 1.249 | 1.096 | 1.106 |
| 2016-17 | 0.926 | 1.032 | 0.998 | 0.986 | 1.072 | 1.284 | 1.118 | 1.104 |
| 2017-18 | 0.934 | 1.048 | 1.040 | 0.974 | 1.112 | 1.306 | 1.144 | 1.093 |
| 2018-19 | 0.947 | 1.047 | 1.014 | 0.979 | 1.141 | 1.314 | 1.119 | 1.098 |
| 2019-20 | 0.952 | 1.044 | 1.009 | 0.989 | 1.162 | 1.320 | 1.132 | 1.111 |
| 2020-21 | 0.969 | 1.071 | 1.046 | 1.013 | 1.164 | 1.325 | 1.164 | 1.122 |
| 2021-22 | 0.956 | 1.048 | 1.008 | 0.961 | 1.168 | 1.328 | 1.148 | 1.127 |
| 2022-23 | 0.984 | 1.072 | 1.014 | 1.022 | 1.195 | 1.342 | 1.173 | 1.138 |
| 2023-24 | 0.987 | 1.080 | 1.063 | 0.997 | 1.192 | 1.352 | 1.165 | 1.145 |
| 2024-25 | 0.978 | 1.087 | 1.036 | 1.004 | 1.139 | 1.339 | 1.142 | 1.131 |
| 2025-26 | 0.981 | 1.081 | 1.024 | 1.012 | 1.158 | 1.349 | 1.167 | 1.139 |

## 1. Size of the change per player (absolute)

Absolute change in Total PC for qualified player-seasons, from changing only that play type. **B → C** is the range a credit curve could cover. A → C and A → B show where today's numbers sit.

### PC/g

| Play type | Comparison | Mean |Δ| | Median |Δ| | 90th pct |Δ| | Max |Δ| | Share with |Δ| ≥ 0.5 |
|---|---|---|---|---|---|---|
| Spot-Up | B → C | 0.035 | 0.001 | 0.112 | 0.44 | 0.0% |
| Spot-Up | A → B | 0 | 0 | 0 | 0 | 0% |
| Spot-Up | A → C | 0.035 | 0.001 | 0.112 | 0.44 | 0.0% |
| Off-Screen | B → C | 0.011 | 0.000 | 0.037 | 0.49 | 0.0% |
| Off-Screen | A → B | 0 | 0 | 0 | 0 | 0% |
| Off-Screen | A → C | 0.011 | 0.000 | 0.037 | 0.49 | 0.0% |
| Handoff | B → C | 0.004 | 0.000 | 0.014 | 0.14 | 0.0% |
| Handoff | A → B | 0 | 0 | 0 | 0 | 0% |
| Handoff | A → C | 0.004 | 0.000 | 0.014 | 0.14 | 0.0% |
| Roll and Pop | B → C | 0.025 | 0.000 | 0.078 | 0.86 | 0.2% |
| Roll and Pop | A → B | 0 | 0 | 0 | 0 | 0% |
| Roll and Pop | A → C | 0.025 | 0.000 | 0.078 | 0.86 | 0.2% |
| Open Rim (cut) | B → C | 0.058 | 0.000 | 0.188 | 1.07 | 1.0% |
| Open Rim (cut) | A → B | 0 | 0 | 0 | 0 | 0% |
| Open Rim (cut) | A → C | 0.058 | 0.000 | 0.188 | 1.07 | 1.0% |
| Putbacks | B → C | 0.024 | 0.000 | 0.078 | 0.61 | 0.0% |
| Putbacks | A → B | 0.096 | 0.062 | 0.247 | 1.05 | 1.0% |
| Putbacks | A → C | 0.073 | 0.045 | 0.191 | 0.51 | 0.0% |
| Transition | B → C | 0.059 | 0.000 | 0.192 | 1.57 | 1.4% |
| Transition | A → B | 0.163 | 0.098 | 0.428 | 2.07 | 6.9% |
| Transition | A → C | 0.111 | 0.079 | 0.279 | 0.65 | 0.9% |
| **All seven together** | B → C | 0.215 | 0.158 | 0.484 | 1.76 | 9.2% |
| **All seven together** | A → B | 0.259 | 0.208 | 0.536 | 2.26 | 12.1% |
| **All seven together** | A → C | 0.133 | 0.100 | 0.297 | 0.98 | 1.5% |

### PC/75

| Play type | Comparison | Mean |Δ| | Median |Δ| | 90th pct |Δ| | Max |Δ| | Share with |Δ| ≥ 0.5 |
|---|---|---|---|---|---|---|
| Spot-Up | B → C | 0.059 | 0.002 | 0.189 | 0.67 | 0.2% |
| Spot-Up | A → B | 0 | 0 | 0 | 0 | 0% |
| Spot-Up | A → C | 0.059 | 0.002 | 0.189 | 0.67 | 0.2% |
| Off-Screen | B → C | 0.015 | 0.000 | 0.051 | 0.52 | 0.0% |
| Off-Screen | A → B | 0 | 0 | 0 | 0 | 0% |
| Off-Screen | A → C | 0.015 | 0.000 | 0.051 | 0.52 | 0.0% |
| Handoff | B → C | 0.006 | 0.000 | 0.020 | 0.16 | 0.0% |
| Handoff | A → B | 0 | 0 | 0 | 0 | 0% |
| Handoff | A → C | 0.006 | 0.000 | 0.020 | 0.16 | 0.0% |
| Roll and Pop | B → C | 0.038 | 0.000 | 0.125 | 0.94 | 0.8% |
| Roll and Pop | A → B | 0 | 0 | 0 | 0 | 0% |
| Roll and Pop | A → C | 0.038 | 0.000 | 0.125 | 0.94 | 0.8% |
| Open Rim (cut) | B → C | 0.095 | 0.000 | 0.322 | 1.34 | 4.2% |
| Open Rim (cut) | A → B | 0 | 0 | 0 | 0 | 0% |
| Open Rim (cut) | A → C | 0.095 | 0.000 | 0.322 | 1.34 | 4.2% |
| Putbacks | B → C | 0.039 | 0.000 | 0.131 | 0.78 | 0.4% |
| Putbacks | A → B | 0.157 | 0.093 | 0.425 | 1.34 | 6.0% |
| Putbacks | A → C | 0.118 | 0.067 | 0.351 | 0.56 | 0.5% |
| Transition | B → C | 0.078 | 0.000 | 0.266 | 1.67 | 2.1% |
| Transition | A → B | 0.230 | 0.167 | 0.565 | 2.21 | 13.4% |
| Transition | A → C | 0.161 | 0.132 | 0.384 | 0.66 | 2.7% |
| **All seven together** | B → C | 0.329 | 0.263 | 0.708 | 2.04 | 22.1% |
| **All seven together** | A → B | 0.386 | 0.363 | 0.706 | 2.41 | 28.4% |
| **All seven together** | A → C | 0.207 | 0.174 | 0.421 | 1.37 | 5.1% |

## 2. League-total shift

Total PC added (+) or removed (−) across all players, per 100 team possessions (≈ per team per game). Mean across seasons, with the range.

| Play type | A → B | A → C | B → C | B → C range by season |
|---|---|---|---|---|
| Spot-Up | +0.00 | +0.36 | +0.36 | +0.28 to +0.44 |
| Off-Screen | +0.00 | +0.12 | +0.12 | +0.05 to +0.23 |
| Handoff | +0.00 | +0.04 | +0.04 | +0.01 to +0.07 |
| Roll and Pop | +0.00 | +0.25 | +0.25 | +0.21 to +0.31 |
| Open Rim (cut) | +0.00 | +0.60 | +0.60 | +0.55 to +0.66 |
| Putbacks | -1.01 | -0.77 | +0.25 | +0.21 to +0.31 |
| Transition | -1.72 | -1.10 | +0.62 | +0.53 to +0.82 |
| **All seven together** | -2.73 | -0.48 | +2.25 | +1.99 to +2.54 |

**Volume above position-expected** (share of each play type's plays that C charges at half court):

| Play type | Share of plays above expected | Players with any plays above (qualified) |
|---|---|---|
| Spot-Up | 15.7% | 54% |
| Off-Screen | 39.9% | 56% |
| Handoff | 28.1% | 53% |
| Roll and Pop | 23.1% | 57% |
| Open Rim (cut) | 22.9% | 54% |
| Putbacks | 24.3% | 59% |
| Transition | 15.3% | 43% |

## 3. Change by position band

Mean change in Total PC/75 (qualified, possession-weighted), by Basketball-Reference position index.

| Play type | Comparison | Guards (1.0–2.33) | Wings (2.33–3.67) | Bigs (3.67–5.0) |
|---|---|---|---|---|
| Spot-Up | A → C | +0.048 | +0.044 | +0.072 |
| Spot-Up | B → C | +0.048 | +0.044 | +0.072 |
| Off-Screen | A → C | +0.023 | +0.023 | +0.012 |
| Off-Screen | B → C | +0.023 | +0.023 | +0.012 |
| Handoff | A → C | +0.009 | +0.008 | +0.003 |
| Handoff | B → C | +0.009 | +0.008 | +0.003 |
| Roll and Pop | A → C | +0.011 | +0.018 | +0.084 |
| Roll and Pop | B → C | +0.011 | +0.018 | +0.084 |
| Open Rim (cut) | A → C | +0.057 | +0.081 | +0.136 |
| Open Rim (cut) | B → C | +0.057 | +0.081 | +0.136 |
| Putbacks | A → B | -0.048 | -0.100 | -0.309 |
| Putbacks | A → C | -0.029 | -0.069 | -0.248 |
| Putbacks | B → C | +0.019 | +0.031 | +0.062 |
| Transition | A → B | -0.416 | -0.265 | -0.108 |
| Transition | A → C | -0.308 | -0.174 | -0.022 |
| Transition | B → C | +0.108 | +0.091 | +0.086 |
| **All seven together** | A → B | -0.464 | -0.365 | -0.417 |
| **All seven together** | A → C | -0.188 | -0.068 | +0.037 |
| **All seven together** | B → C | +0.275 | +0.296 | +0.454 |

## 4. Biggest movers (Total PC/g)

Qualified player-seasons. Before = current (A). Putbacks first, since that is where A differs most.

**Putbacks, A → B (s = 0) — biggest down**

| Player | Season | Pos. index | Total PC/g now (A) | Change | After |
|---|---|---|---|---|---|
| Andre Drummond | 2014-15 | 5.00 | -0.89 | -1.05 | -1.94 |
| Andre Drummond | 2013-14 | 5.00 | -0.03 | -0.89 | -0.93 |
| Andre Drummond | 2017-18 | 5.00 | -1.20 | -0.88 | -2.09 |
| Andre Drummond | 2015-16 | 5.00 | -1.40 | -0.83 | -2.23 |
| Andre Drummond | 2018-19 | 5.00 | -1.46 | -0.79 | -2.26 |
| Clint Capela | 2020-21 | 5.00 | -0.51 | -0.73 | -1.24 |
| Enes Freedom | 2014-15 | 4.70 | -0.59 | -0.72 | -1.31 |
| Andre Drummond | 2016-17 | 5.00 | -1.69 | -0.65 | -2.34 |
| Steven Adams | 2017-18 | 5.00 | -0.16 | -0.65 | -0.82 |
| Moses Brown | 2020-21 | 5.00 | -1.88 | -0.65 | -2.53 |

**Putbacks, A → C (step) — biggest down**

| Player | Season | Pos. index | Total PC/g now (A) | Change | After |
|---|---|---|---|---|---|
| DeMarcus Cousins | 2014-15 | 4.99 | 1.20 | -0.51 | 0.69 |
| DeAndre Jordan | 2014-15 | 5.00 | 0.54 | -0.50 | 0.03 |
| Nikola Vučević | 2014-15 | 4.89 | 1.35 | -0.46 | 0.89 |
| Joakim Noah | 2014-15 | 5.00 | -0.82 | -0.44 | -1.26 |
| Andre Drummond | 2014-15 | 5.00 | -0.89 | -0.44 | -1.33 |
| DeAndre Jordan | 2013-14 | 4.99 | -0.38 | -0.44 | -0.82 |
| Joakim Noah | 2013-14 | 5.00 | -0.10 | -0.43 | -0.53 |
| Tyson Chandler | 2014-15 | 5.00 | 0.19 | -0.43 | -0.24 |
| Dwight Howard | 2013-14 | 4.96 | 1.47 | -0.43 | 1.04 |
| Brook Lopez | 2014-15 | 5.00 | 0.65 | -0.42 | 0.22 |

**All seven, A → C (step) — biggest down**

| Player | Season | Pos. index | Total PC/g now (A) | Change | After |
|---|---|---|---|---|---|
| John Wall | 2013-14 | 1.00 | 3.58 | -0.67 | 2.91 |
| Chris Paul | 2013-14 | 1.00 | 7.57 | -0.66 | 6.91 |
| Brandon Jennings | 2013-14 | 1.00 | 1.83 | -0.63 | 1.20 |
| Ty Lawson | 2014-15 | 1.04 | 4.42 | -0.63 | 3.80 |
| Kyrie Irving | 2014-15 | 1.01 | 5.56 | -0.62 | 4.94 |
| Isaiah Thomas | 2013-14 | 1.00 | 3.96 | -0.62 | 3.34 |
| Chris Paul | 2014-15 | 1.00 | 8.06 | -0.62 | 7.44 |
| Stephen Curry | 2013-14 | 1.00 | 5.77 | -0.61 | 5.15 |
| John Wall | 2014-15 | 1.06 | 3.88 | -0.61 | 3.27 |
| Ty Lawson | 2013-14 | 1.24 | 3.51 | -0.61 | 2.90 |
| Eric Bledsoe | 2013-14 | 1.04 | 2.47 | -0.60 | 1.86 |
| Darren Collison | 2014-15 | 1.00 | 3.67 | -0.57 | 3.10 |
| Kyle Lowry | 2013-14 | 1.00 | 4.30 | -0.56 | 3.74 |
| Eric Bledsoe | 2014-15 | 1.19 | 1.85 | -0.56 | 1.30 |
| Jrue Holiday | 2013-14 | 1.06 | 2.61 | -0.55 | 2.06 |

**All seven, A → C (step) — biggest up**

| Player | Season | Pos. index | Total PC/g now (A) | Change | After |
|---|---|---|---|---|---|
| Jarrett Allen | 2023-24 | 4.99 | 0.13 | +0.98 | 1.11 |
| Zion Williamson | 2019-20 | 4.08 | 0.67 | +0.92 | 1.59 |
| Domantas Sabonis | 2019-20 | 4.47 | 0.50 | +0.90 | 1.40 |
| Evan Mobley | 2023-24 | 4.46 | 0.06 | +0.86 | 0.92 |
| Joel Embiid | 2022-23 | 5.00 | 4.31 | +0.79 | 5.10 |
| Bam Adebayo | 2019-20 | 4.43 | 0.39 | +0.75 | 1.15 |
| Derrick Favors | 2014-15 | 4.25 | -0.08 | +0.74 | 0.66 |
| Jarrett Allen | 2025-26 | 5.00 | 0.38 | +0.72 | 1.10 |
| Mark Williams | 2024-25 | 4.99 | 0.36 | +0.71 | 1.07 |
| Nikola Vučević | 2021-22 | 5.00 | -1.51 | +0.70 | -0.81 |
| John Collins | 2018-19 | 4.18 | 0.58 | +0.68 | 1.26 |
| Nikola Vučević | 2020-21 | 5.00 | 0.94 | +0.68 | 1.62 |
| Amen Thompson | 2025-26 | 1.18 | 1.82 | +0.65 | 2.47 |
| John Collins | 2019-20 | 4.47 | 1.60 | +0.64 | 2.24 |
| Evan Mobley | 2022-23 | 4.44 | -0.59 | +0.64 | 0.05 |

**All seven, A → B (s = 0) — biggest down**

| Player | Season | Pos. index | Total PC/g now (A) | Change | After |
|---|---|---|---|---|---|
| Russell Westbrook | 2014-15 | 1.31 | 4.46 | -2.26 | 2.20 |
| Russell Westbrook | 2013-14 | 1.28 | 3.37 | -1.70 | 1.66 |
| Russell Westbrook | 2015-16 | 1.06 | 4.99 | -1.67 | 3.32 |
| James Harden | 2013-14 | 2.07 | 5.99 | -1.65 | 4.35 |
| Russell Westbrook | 2016-17 | 1.09 | 2.50 | -1.58 | 0.92 |
| Giannis Antetokounmpo | 2021-22 | 4.33 | 5.80 | -1.51 | 4.29 |
| Giannis Antetokounmpo | 2022-23 | 4.41 | 3.08 | -1.50 | 1.58 |
| Giannis Antetokounmpo | 2019-20 | 4.23 | 4.60 | -1.49 | 3.11 |
| John Wall | 2015-16 | 1.21 | 2.96 | -1.48 | 1.49 |
| John Wall | 2014-15 | 1.06 | 3.88 | -1.47 | 2.41 |

## 4b. Does position matter?

D = the same step rule as C, but the step sits at league-average volume for everyone, ignoring position. D → C is the effect of position alone. For transition, A → D is the effect of fixing today's threshold (`TR_AVG_PLAYS`, an average of scoring plays, compared with scoring + playmaking plays) with no other change.

| Play type | Comparison | Mean |Δ| PC/75 | Max |Δ| PC/75 | League shift per 100 team poss | Guards (1.0–2.33) | Wings (2.33–3.67) | Bigs (3.67–5.0) |
|---|---|---|---|---|---|---|---|
| Spot-Up | D → C | 0.036 | 0.21 | -0.10 | -0.003 | -0.061 | +0.008 |
| Off-Screen | D → C | 0.007 | 0.07 | -0.02 | -0.007 | -0.010 | +0.005 |
| Handoff | D → C | 0.004 | 0.03 | -0.02 | -0.008 | -0.003 | +0.002 |
| Roll and Pop | D → C | 0.077 | 0.49 | -0.38 | +0.011 | +0.014 | -0.185 |
| Open Rim (cut) | D → C | 0.115 | 0.62 | -0.38 | +0.043 | +0.036 | -0.233 |
| Putbacks | D → C | 0.052 | 0.36 | -0.19 | +0.017 | +0.017 | -0.110 |
| Putbacks | A → D | 0.085 | 0.20 | -0.58 | -0.045 | -0.086 | -0.138 |
| Transition | D → C | 0.058 | 0.37 | -0.22 | -0.122 | -0.018 | +0.046 |
| Transition | A → D | 0.122 | 0.29 | -0.88 | -0.186 | -0.157 | -0.067 |
| **All seven together** | D → C | 0.247 | 1.33 | -1.31 | -0.069 | -0.025 | -0.467 |
| **All seven together** | A → D | 0.306 | 2.17 | +0.82 | -0.119 | -0.043 | +0.504 |

## 5. Rankings

Spearman rank correlation of Total PC across qualified players, within season, averaged over seasons. Top-50 churn: of the top 50 by Total PC/g under the first variant, how many move more than 5 places / drop out of the top 50 under the second (mean per season).

| Comparison | Spearman PC/g | Spearman PC/75 | Top-50 moving > 5 places | Top-50 dropping out |
|---|---|---|---|---|
| B vs C | 0.9873 | 0.9862 | 9.3 | 3.1 |
| A vs C | 0.9916 | 0.9887 | 6.3 | 2.3 |
| A vs B | 0.9902 | 0.9908 | 9.2 | 2.4 |
| D vs C | 0.9826 | 0.9762 | 4.7 | 2.2 |

Per play type (only that play type changed), B vs C:

| Play type | Spearman PC/75 | Top-50 moving > 5 places | Top-50 dropping out |
|---|---|---|---|
| Spot-Up | 0.9983 | 0.2 | 0.8 |
| Off-Screen | 0.9997 | 0.5 | 0.5 |
| Handoff | 1.0000 | 0.0 | 0.2 |
| Roll and Pop | 0.9983 | 0.7 | 0.7 |
| Open Rim (cut) | 0.9941 | 1.3 | 1.0 |
| Putbacks | 0.9989 | 0.1 | 0.5 |
| Transition | 0.9973 | 4.4 | 1.5 |

### Year-over-year stability

Correlation of each variant's Total PC/75 with the same player's next season (Poss ≥ 600 both seasons). Higher = more repeatable. Same test used to set PADDING_VOLUME.

3783 consecutive-season pairs.

| Variant | r (PC/75) | r (PC/g) |
|---|---|---|
| A | 0.7200 | 0.8023 |
| B | 0.7143 | 0.7911 |
| C | 0.7093 | 0.7947 |
| D | 0.6972 | 0.7898 |

