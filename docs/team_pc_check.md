# Do players' PC add up to their teams' points above average?

**Generated:** 2026-12-07 01:26 UTC  
**Script:** `scripts/analysis/team_pc_check.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 10

For each team-season, we add up player PC (season totals) and compare it with the team's points above the league average for its possessions. Both are per 100 team possessions. Each player counts for the team NBA.com lists him with, on both sides. Players without pbpstats possessions get possessions from minutes. 390 team-seasons, 2013-14 to 2025-26.

## League totals

PC per 100 team possessions, added up across the league. Each part should be close to zero.

| Season | On-ball | Off-ball | Transition | Scoring | Playmaking | Total |
|---|---|---|---|---|---|---|
| 2013-14 | +0.09 | +0.00 | +0.00 | -0.52 | +0.62 | +0.09 |
| 2014-15 | +0.08 | -0.00 | +0.00 | -0.53 | +0.62 | +0.08 |
| 2015-16 | +0.13 | +0.00 | +0.00 | -0.23 | +0.36 | +0.13 |
| 2016-17 | +0.11 | +0.00 | +0.00 | +0.06 | +0.05 | +0.11 |
| 2017-18 | +0.04 | -0.02 | +0.00 | -0.56 | +0.58 | +0.02 |
| 2018-19 | -0.03 | -0.00 | +0.00 | -0.81 | +0.78 | -0.03 |
| 2019-20 | -0.06 | -0.00 | -0.00 | -1.70 | +1.64 | -0.07 |
| 2020-21 | -0.04 | -0.00 | -0.00 | -1.46 | +1.43 | -0.04 |
| 2021-22 | -0.02 | -0.00 | +0.00 | -1.28 | +1.26 | -0.02 |
| 2022-23 | -0.03 | -0.00 | -0.00 | -1.91 | +1.88 | -0.03 |
| 2023-24 | -0.06 | +0.00 | +0.00 | -1.79 | +1.73 | -0.06 |
| 2024-25 | -0.06 | -0.00 | -0.00 | -1.91 | +1.85 | -0.06 |
| 2025-26 | -0.07 | -0.00 | +0.00 | -1.97 | +1.90 | -0.07 |

## Team totals against team points above average

A slope of 1 means team PC moves one for one with team scoring. Above 1, PC spreads teams out more than their scoring does, which points to some advantages being counted twice.

Total PC, all team-seasons: slope 0.85, intercept -0.05, correlation 0.77, residual SD 2.92. Team points above average: SD 4.09 per 100 possessions.

Within each season (each season's league total taken out first), by part. The slopes of On-ball, Off-ball and Transition add up to Total's, as do Scoring and Playmaking.

| Part | Slope | Correlation | Residual SD |
|---|---|---|---|
| On-ball | 0.40 | 0.71 | 1.60 |
| Off-ball | 0.31 | 0.66 | 1.44 |
| Transition | 0.14 | 0.51 | 1.00 |
| Scoring | 0.67 | 0.77 | 2.24 |
| Playmaking | 0.18 | 0.50 | 1.29 |
| Total | 0.85 | 0.77 | 2.91 |

