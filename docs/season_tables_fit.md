# Starting zone table for each season

Generated 2026-12-10 08:57 UTC by `scripts/analysis/fit_season_tables.py`.

Each season's table is fitted on that season and the ones before it (weights 1.0, 0.7, 0.5, most recent first, then 0.5 further back), with no cost for changes from the current table. Score: share of each player's assisted and unassisted makes placed in the wrong zone, averaged, then over players weighted by FGA (lower is better).

## How many seasons

Fit on the window ending the season before, scored on the season itself; mean over 2016-17 to 2025-26. We use the fewest seasons within 0.3% of the lowest: 3 seasons. Early seasons have fewer earlier seasons than a long window asks for; there the window holds all of them. Move: average change in a starting number from one season's table to the next.

| Seasons in the window | Mean score, next season | vs lowest | Move |
|---|---|---|---|
| 1 season | 5.951% | +0.8% | 0.093 |
| 2 seasons | 5.960% | +0.9% | 0.069 |
| 3 seasons | 5.908% | +0.0% | 0.065 |
| 4 seasons | 5.915% | +0.1% | 0.050 |
| 6 seasons | 5.906% | +0.0% | 0.044 |
| every earlier season | 5.912% | +0.1% | 0.038 |

## Next season, by season

| Season | 1 season | 2 seasons | 3 seasons | 4 seasons | 6 seasons | every earlier season | Current table | One table, fitted on every season (uses later seasons) |
|---|---|---|---|---|---|---|---|---|
| 2016-17 | 5.79% | 5.72% | 5.72% | 5.72% | 5.72% | 5.72% | 6.21% | 5.74% |
| 2017-18 | 5.51% | 5.49% | 5.49% | 5.45% | 5.45% | 5.45% | 6.04% | 5.50% |
| 2018-19 | 5.64% | 5.63% | 5.62% | 5.59% | 5.60% | 5.60% | 5.97% | 5.63% |
| 2019-20 | 8.55% | 8.71% | 8.38% | 8.48% | 8.40% | 8.40% | 7.65% | 7.82% |
| 2020-21 | 6.44% | 6.29% | 6.24% | 6.18% | 6.10% | 6.11% | 6.21% | 5.91% |
| 2021-22 | 5.51% | 5.77% | 5.62% | 5.67% | 5.58% | 5.57% | 5.64% | 5.43% |
| 2022-23 | 5.51% | 5.51% | 5.56% | 5.55% | 5.57% | 5.58% | 5.81% | 5.48% |
| 2023-24 | 5.60% | 5.54% | 5.53% | 5.63% | 5.61% | 5.61% | 5.73% | 5.55% |
| 2024-25 | 5.28% | 5.27% | 5.27% | 5.26% | 5.36% | 5.38% | 5.60% | 5.34% |
| 2025-26 | 5.67% | 5.66% | 5.65% | 5.62% | 5.67% | 5.71% | 5.96% | 5.70% |

## Each season's own table on that season

| Season | Score |
|---|---|
| 2013-14 | 5.68% |
| 2014-15 | 5.65% |
| 2015-16 | 5.68% |
| 2016-17 | 5.63% |
| 2017-18 | 5.35% |
| 2018-19 | 5.52% |
| 2019-20 | 7.16% |
| 2020-21 | 5.91% |
| 2021-22 | 5.41% |
| 2022-23 | 5.39% |
| 2023-24 | 5.46% |
| 2024-25 | 5.21% |
| 2025-26 | 5.55% |

## How much each number moves across seasons

Starting numbers (two-point shares rescaled to sum to 1). Current: the table before fitting.

| Play type | Number | Current | Lowest | Highest | 2025-26 |
|---|---|---|---|---|---|
| ISO | share of twos at 0-3 | 0.35 | 0.12 | 0.45 | 0.16 |
| ISO | share of twos at 3-10 | 0.25 | 0.31 | 0.67 | 0.49 |
| ISO | share of twos at 10-16 | 0.20 | 0.04 | 0.34 | 0.27 |
| ISO | share of twos at 16-3PT | 0.20 | 0.07 | 0.19 | 0.08 |
| PnR Ball Handler | share of twos at 0-3 | 0.35 | 0.34 | 0.61 | 0.42 |
| PnR Ball Handler | share of twos at 3-10 | 0.30 | 0.16 | 0.45 | 0.40 |
| PnR Ball Handler | share of twos at 10-16 | 0.18 | 0.08 | 0.19 | 0.13 |
| PnR Ball Handler | share of twos at 16-3PT | 0.17 | 0.03 | 0.17 | 0.04 |
| Post-Up | share of twos at 0-3 | 0.35 | 0.06 | 0.36 | 0.06 |
| Post-Up | share of twos at 3-10 | 0.40 | 0.16 | 0.53 | 0.22 |
| Post-Up | share of twos at 10-16 | 0.20 | 0.30 | 0.69 | 0.69 |
| Post-Up | share of twos at 16-3PT | 0.05 | 0.01 | 0.09 | 0.04 |
| Post-Up | catch-and-shoot share of 2-pt jumpers | 0.00 | 0.07 | 0.24 | 0.14 |
| Misc | share of twos at 0-3 | 0.45 | 0.31 | 0.76 | 0.36 |
| Misc | share of twos at 3-10 | 0.25 | 0.06 | 0.27 | 0.15 |
| Misc | share of twos at 10-16 | 0.15 | 0.03 | 0.48 | 0.48 |
| Misc | share of twos at 16-3PT | 0.15 | 0.01 | 0.38 | 0.01 |
| Roll/Pop | share of twos at 0-3 | 0.65 | 0.37 | 0.78 | 0.41 |
| Roll/Pop | share of twos at 3-10 | 0.22 | 0.11 | 0.40 | 0.32 |
| Roll/Pop | share of twos at 10-16 | 0.08 | 0.02 | 0.28 | 0.24 |
| Roll/Pop | share of twos at 16-3PT | 0.05 | 0.03 | 0.14 | 0.03 |
| Roll/Pop | catch-and-shoot share of 2-pt jumpers | 0.80 | 0.04 | 0.46 | 0.05 |
| Roll/Pop | catch-and-shoot share of threes | 0.95 | 0.37 | 1.00 | 0.66 |
| Handoff | share of twos at 0-3 | 0.40 | 0.10 | 0.65 | 0.29 |
| Handoff | share of twos at 3-10 | 0.25 | 0.26 | 0.65 | 0.64 |
| Handoff | share of twos at 10-16 | 0.17 | 0.03 | 0.27 | 0.05 |
| Handoff | share of twos at 16-3PT | 0.18 | 0.02 | 0.27 | 0.02 |
| Handoff | catch-and-shoot share of 2-pt jumpers | 0.10 | 0.35 | 0.85 | 0.65 |
| Handoff | catch-and-shoot share of threes | 0.35 | 0.00 | 0.62 | 0.09 |
| Spot-Up | share of twos at 0-3 | 0.30 | 0.21 | 0.56 | 0.30 |
| Spot-Up | share of twos at 3-10 | 0.25 | 0.09 | 0.36 | 0.36 |
| Spot-Up | share of twos at 10-16 | 0.22 | 0.10 | 0.31 | 0.24 |
| Spot-Up | share of twos at 16-3PT | 0.23 | 0.07 | 0.32 | 0.10 |
| Spot-Up | catch-and-shoot share of 2-pt jumpers | 0.35 | 0.17 | 0.69 | 0.17 |
| Spot-Up | catch-and-shoot share of threes | 0.92 | 0.27 | 0.96 | 0.35 |
| Off-Screen | share of twos at 0-3 | 0.25 | 0.21 | 0.51 | 0.31 |
| Off-Screen | share of twos at 3-10 | 0.25 | 0.06 | 0.54 | 0.54 |
| Off-Screen | share of twos at 10-16 | 0.25 | 0.08 | 0.38 | 0.08 |
| Off-Screen | share of twos at 16-3PT | 0.25 | 0.06 | 0.37 | 0.07 |
| Off-Screen | catch-and-shoot share of 2-pt jumpers | 0.35 | 0.00 | 0.79 | 0.11 |
| Off-Screen | catch-and-shoot share of threes | 0.75 | 0.36 | 1.00 | 0.36 |
| Cut | share of twos at 0-3 | 0.80 | 0.71 | 0.90 | 0.74 |
| Cut | share of twos at 3-10 | 0.20 | 0.10 | 0.29 | 0.26 |
| Putbacks | share of twos at 0-3 | 0.80 | 0.63 | 0.91 | 0.77 |
| Putbacks | share of twos at 3-10 | 0.20 | 0.09 | 0.37 | 0.23 |
| Transition | share of twos at 0-3 | 0.70 | 0.37 | 0.71 | 0.62 |
| Transition | share of twos at 3-10 | 0.20 | 0.08 | 0.34 | 0.27 |
| Transition | share of twos at 10-16 | 0.08 | 0.08 | 0.30 | 0.10 |
| Transition | share of twos at 16-3PT | 0.02 | 0.01 | 0.10 | 0.01 |
| Transition | catch-and-shoot share of 2-pt jumpers | 0.05 | 0.00 | 0.26 | 0.00 |
| Transition | catch-and-shoot share of threes | 0.60 | 0.18 | 1.00 | 1.00 |
