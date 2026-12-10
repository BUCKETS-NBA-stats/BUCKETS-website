# Fitting the starting zone table

Generated 2026-12-10 04:31 UTC by `scripts/analysis/fit_starting_table.py`. Seasons 2013-14 to 2025-26, 6,815 player-seasons.

Score: share of each player's assisted and unassisted makes placed in the wrong zone, averaged, then over players weighted by FGA (lower is better). Assisted rates fixed (that season and the one before).

## Scores

| Table | Weight on changes | All players | Players whose expected assisted total is within 20% of the real one | 2013-14 to 2018-19 | 2019-20 to 2025-26 |
|---|---|---|---|---|---|
| Current | – | 6.12% | 5.89% | 6.21% | 6.05% |
| Smallest changes | 0.0001 | 5.83% | 5.63% | 5.78% | 5.86% |
| Largest changes | 0 | 5.78% | 5.59% | 5.70% | 5.85% |

## The tables

Changes as a share of the current number (Post-Up's catch-and-shoot share: the change itself).

| Play type | Number | Current | Smallest changes | Largest changes |
|---|---|---|---|---|
| ISO | 0-3 | 0.35 | 0.28 (-21%) | 0.28 (-21%) |
| ISO | 3-10 | 0.25 | 0.40 (+59%) | 0.42 (+67%) |
| ISO | 10-16 | 0.20 | 0.18 (-11%) | 0.15 (-26%) |
| ISO | 16-3PT | 0.20 | 0.15 (-26%) | 0.16 (-21%) |
| PnR Ball Handler | 0-3 | 0.35 | 0.45 (+29%) | 0.51 (+45%) |
| PnR Ball Handler | 3-10 | 0.30 | 0.28 (-7%) | 0.27 (-9%) |
| PnR Ball Handler | 10-16 | 0.18 | 0.14 (-20%) | 0.11 (-37%) |
| PnR Ball Handler | 16-3PT | 0.17 | 0.13 (-25%) | 0.11 (-36%) |
| Post-Up | 0-3 | 0.35 | 0.27 (-24%) | 0.19 (-45%) |
| Post-Up | 3-10 | 0.40 | 0.34 (-16%) | 0.28 (-31%) |
| Post-Up | 10-16 | 0.20 | 0.38 (+90%) | 0.51 (+157%) |
| Post-Up | 16-3PT | 0.05 | 0.02 (-63%) | 0.02 (-66%) |
| Post-Up | catch-and-shoot share of 2-pt jumpers | 0.00 | 0.15 (+0.15) | 0.17 (+0.17) |
| Post-Up | catch-and-shoot share of threes | 0.00 | 0.00 | 0.00 |
| Misc | 0-3 | 0.45 | 0.48 (+6%) | 0.56 (+25%) |
| Misc | 3-10 | 0.25 | 0.21 (-15%) | 0.10 (-61%) |
| Misc | 10-16 | 0.15 | 0.15 | 0.13 (-12%) |
| Misc | 16-3PT | 0.15 | 0.16 (+8%) | 0.21 (+39%) |
| Roll/Pop | 0-3 | 0.65 | 0.62 (-4%) | 0.57 (-13%) |
| Roll/Pop | 3-10 | 0.22 | 0.25 (+14%) | 0.24 (+7%) |
| Roll/Pop | 10-16 | 0.08 | 0.07 (-14%) | 0.10 (+23%) |
| Roll/Pop | 16-3PT | 0.05 | 0.06 (+19%) | 0.10 (+97%) |
| Roll/Pop | catch-and-shoot share of 2-pt jumpers | 0.80 | 0.34 (-58%) | 0.40 (-50%) |
| Roll/Pop | catch-and-shoot share of threes | 0.95 | 0.99 (+4%) | 1.00 (+5%) |
| Handoff | 0-3 | 0.40 | 0.45 (+12%) | 0.41 (+2%) |
| Handoff | 3-10 | 0.25 | 0.41 (+66%) | 0.47 (+89%) |
| Handoff | 10-16 | 0.17 | 0.06 (-64%) | 0.05 (-69%) |
| Handoff | 16-3PT | 0.18 | 0.08 (-56%) | 0.07 (-63%) |
| Handoff | catch-and-shoot share of 2-pt jumpers | 0.10 | 0.11 (+14%) | 0.50 (+400%) |
| Handoff | catch-and-shoot share of threes | 0.35 | 0.26 (-25%) | 0.09 (-73%) |
| Spot-Up | 0-3 | 0.30 | 0.34 (+15%) | 0.37 (+24%) |
| Spot-Up | 3-10 | 0.25 | 0.25 | 0.22 (-14%) |
| Spot-Up | 10-16 | 0.22 | 0.18 (-17%) | 0.17 (-22%) |
| Spot-Up | 16-3PT | 0.23 | 0.23 | 0.24 (+4%) |
| Spot-Up | catch-and-shoot share of 2-pt jumpers | 0.35 | 0.35 | 0.48 (+36%) |
| Spot-Up | catch-and-shoot share of threes | 0.92 | 0.60 (-35%) | 0.59 (-35%) |
| Off-Screen | 0-3 | 0.25 | 0.33 (+30%) | 0.44 (+76%) |
| Off-Screen | 3-10 | 0.25 | 0.22 (-10%) | 0.22 (-13%) |
| Off-Screen | 10-16 | 0.25 | 0.21 (-17%) | 0.14 (-46%) |
| Off-Screen | 16-3PT | 0.25 | 0.24 (-4%) | 0.21 (-17%) |
| Off-Screen | catch-and-shoot share of 2-pt jumpers | 0.35 | 0.39 (+12%) | 0.33 (-5%) |
| Off-Screen | catch-and-shoot share of threes | 0.75 | 0.99 (+32%) | 1.00 (+33%) |
| Cut | 0-3 | 0.80 | 0.84 (+5%) | 0.85 (+7%) |
| Cut | 3-10 | 0.20 | 0.16 (-19%) | 0.15 (-27%) |
| Putbacks | 0-3 | 0.80 | 0.81 (+1%) | 0.82 (+3%) |
| Putbacks | 3-10 | 0.20 | 0.19 (-4%) | 0.18 (-11%) |
| Transition | 0-3 | 0.70 | 0.65 (-7%) | 0.64 (-9%) |
| Transition | 3-10 | 0.20 | 0.18 (-8%) | 0.17 (-15%) |
| Transition | 10-16 | 0.08 | 0.13 (+59%) | 0.12 (+55%) |
| Transition | 16-3PT | 0.02 | 0.04 (+75%) | 0.07 (+232%) |
| Transition | catch-and-shoot share of 2-pt jumpers | 0.05 | 0.05 | 0.13 (+159%) |
| Transition | catch-and-shoot share of threes | 0.60 | 0.63 (+5%) | 0.49 (-19%) |

## What the estimate ends up with

League totals over every player and season, after each player's grid is scaled to his own totals (play types, zones, catch-and-shoot vs pull-up, description minimums). This, not the starting table, is what the context columns show.

| Play type | Number | Current | Smallest changes | Largest changes |
|---|---|---|---|---|
| ISO | share of 2PA at 0-3 | 0.26 | 0.19 | 0.18 |
| ISO | share of 2PA at 3-10 | 0.27 | 0.38 | 0.40 |
| ISO | share of 2PA at 10-16 | 0.22 | 0.19 | 0.18 |
| ISO | share of 2PA at 16-3PT | 0.26 | 0.24 | 0.25 |
| ISO | 3PA share of FGA | 0.23 | 0.23 | 0.23 |
| PnR Ball Handler | share of 2PA at 0-3 | 0.25 | 0.30 | 0.32 |
| PnR Ball Handler | share of 2PA at 3-10 | 0.31 | 0.28 | 0.28 |
| PnR Ball Handler | share of 2PA at 10-16 | 0.21 | 0.19 | 0.19 |
| PnR Ball Handler | share of 2PA at 16-3PT | 0.23 | 0.22 | 0.20 |
| PnR Ball Handler | 3PA share of FGA | 0.26 | 0.26 | 0.26 |
| Post-Up | share of 2PA at 0-3 | 0.26 | 0.19 | 0.16 |
| Post-Up | share of 2PA at 3-10 | 0.47 | 0.38 | 0.37 |
| Post-Up | share of 2PA at 10-16 | 0.20 | 0.38 | 0.44 |
| Post-Up | share of 2PA at 16-3PT | 0.07 | 0.05 | 0.04 |
| Post-Up | catch-and-shoot share of 2-pt jumpers | 0.00 | 0.37 | 0.33 |
| Post-Up | 3PA share of FGA | 0.02 | 0.02 | 0.02 |
| Misc | share of 2PA at 0-3 | 0.36 | 0.36 | 0.42 |
| Misc | share of 2PA at 3-10 | 0.30 | 0.25 | 0.13 |
| Misc | share of 2PA at 10-16 | 0.16 | 0.16 | 0.16 |
| Misc | share of 2PA at 16-3PT | 0.19 | 0.23 | 0.28 |
| Misc | 3PA share of FGA | 0.30 | 0.30 | 0.30 |
| Roll/Pop | share of 2PA at 0-3 | 0.41 | 0.43 | 0.40 |
| Roll/Pop | share of 2PA at 3-10 | 0.23 | 0.30 | 0.30 |
| Roll/Pop | share of 2PA at 10-16 | 0.19 | 0.10 | 0.11 |
| Roll/Pop | share of 2PA at 16-3PT | 0.18 | 0.17 | 0.19 |
| Roll/Pop | catch-and-shoot share of 2-pt jumpers | 0.95 | 0.75 | 0.72 |
| Roll/Pop | catch-and-shoot share of 3PA | 0.98 | 1.00 | 1.00 |
| Roll/Pop | 3PA share of FGA | 0.25 | 0.25 | 0.25 |
| Handoff | share of 2PA at 0-3 | 0.28 | 0.31 | 0.27 |
| Handoff | share of 2PA at 3-10 | 0.26 | 0.43 | 0.51 |
| Handoff | share of 2PA at 10-16 | 0.20 | 0.09 | 0.08 |
| Handoff | share of 2PA at 16-3PT | 0.26 | 0.17 | 0.13 |
| Handoff | catch-and-shoot share of 2-pt jumpers | 0.12 | 0.13 | 0.39 |
| Handoff | catch-and-shoot share of 3PA | 0.56 | 0.62 | 0.48 |
| Handoff | 3PA share of FGA | 0.41 | 0.40 | 0.41 |
| Spot-Up | share of 2PA at 0-3 | 0.20 | 0.22 | 0.24 |
| Spot-Up | share of 2PA at 3-10 | 0.26 | 0.25 | 0.25 |
| Spot-Up | share of 2PA at 10-16 | 0.23 | 0.19 | 0.18 |
| Spot-Up | share of 2PA at 16-3PT | 0.31 | 0.34 | 0.33 |
| Spot-Up | catch-and-shoot share of 2-pt jumpers | 0.48 | 0.46 | 0.47 |
| Spot-Up | catch-and-shoot share of 3PA | 0.96 | 0.90 | 0.92 |
| Spot-Up | 3PA share of FGA | 0.70 | 0.70 | 0.70 |
| Off-Screen | share of 2PA at 0-3 | 0.15 | 0.18 | 0.24 |
| Off-Screen | share of 2PA at 3-10 | 0.21 | 0.19 | 0.20 |
| Off-Screen | share of 2PA at 10-16 | 0.26 | 0.22 | 0.18 |
| Off-Screen | share of 2PA at 16-3PT | 0.38 | 0.41 | 0.37 |
| Off-Screen | catch-and-shoot share of 2-pt jumpers | 0.45 | 0.45 | 0.32 |
| Off-Screen | catch-and-shoot share of 3PA | 0.86 | 1.00 | 1.00 |
| Off-Screen | 3PA share of FGA | 0.47 | 0.46 | 0.46 |
| Cut | share of 2PA at 0-3 | 0.71 | 0.75 | 0.76 |
| Cut | share of 2PA at 3-10 | 0.29 | 0.25 | 0.24 |
| Cut | catch-and-shoot share of 3PA | 1.00 | 1.00 | 1.00 |
| Putbacks | share of 2PA at 0-3 | 0.78 | 0.78 | 0.78 |
| Putbacks | share of 2PA at 3-10 | 0.22 | 0.22 | 0.22 |
| Putbacks | catch-and-shoot share of 3PA | 1.00 | 1.00 | 1.00 |
| Putbacks | 3PA share of FGA | 0.03 | 0.03 | 0.03 |
| Transition | share of 2PA at 0-3 | 0.61 | 0.56 | 0.53 |
| Transition | share of 2PA at 3-10 | 0.25 | 0.23 | 0.22 |
| Transition | share of 2PA at 10-16 | 0.10 | 0.15 | 0.15 |
| Transition | share of 2PA at 16-3PT | 0.04 | 0.06 | 0.10 |
| Transition | catch-and-shoot share of 2-pt jumpers | 0.11 | 0.08 | 0.13 |
| Transition | catch-and-shoot share of 3PA | 0.76 | 0.87 | 0.85 |
| Transition | 3PA share of FGA | 0.37 | 0.37 | 0.37 |

## Choosing the weight

Fit on half the players, scored on the other half, both ways (straight-line approximation). Every weight within 0.3% of the best held-out score is equally good; the two ends of that range are fitted above.

| Weight | Held-out score | Within range |
|---|---|---|
| 0 | 5.874% | yes |
| 1e-05 | 5.875% | yes |
| 2.2e-05 | 5.876% | yes |
| 4.6e-05 | 5.880% | yes |
| 0.0001 | 5.886% | yes |
| 0.00022 | 5.892% |  |
| 0.00046 | 5.909% |  |
| 0.001 | 5.930% |  |
| 0.0022 | 5.959% |  |
| 0.0046 | 5.985% |  |
| 0.01 | 6.015% |  |
| 0.022 | 6.052% |  |
| 0.046 | 6.080% |  |
| 0.1 | 6.100% |  |
| 0.22 | 6.117% |  |
| 0.46 | 6.117% |  |
| 1 | 6.120% |  |

## One table for every season?

Each end fitted on one half of the seasons, scored on both halves.

| Weight | Fitted on | Score, 2013-14 to 2018-19 | Score, 2019-20 to 2025-26 |
|---|---|---|---|
| Smallest changes | all seasons | 5.78% | 5.86% |
| Smallest changes | 2013-14 to 2018-19 | 5.70% | 5.97% |
| Smallest changes | 2019-20 to 2025-26 | 5.96% | 5.84% |
| Largest changes | all seasons | 5.70% | 5.85% |
| Largest changes | 2013-14 to 2018-19 | 5.65% | 6.02% |
| Largest changes | 2019-20 to 2025-26 | 5.95% | 5.82% |

## Rounds

| Weight | Round | Score (full run) | Largest move | Kept |
|---|---|---|---|---|
| Smallest changes | 1 | 5.853% | 0.200 | yes |
| Smallest changes | 2 | 5.853% | 0.332 | no |
| Smallest changes | 3 | 5.845% | 0.204 | yes |
| Smallest changes | 4 | 5.839% | 0.157 | yes |
| Smallest changes | 5 | 5.844% | 0.162 | no |
| Smallest changes | 6 | 5.831% | 0.101 | yes |
| Smallest changes | 7 | 5.834% | 0.108 | no |
| Smallest changes | 8 | 5.827% | 0.058 | no |
| Smallest changes | 9 | 5.826% | 0.029 | yes |
| Smallest changes | 10 | 5.827% | 0.030 | no |
| Largest changes | 1 | 5.815% | 0.244 | yes |
| Largest changes | 2 | 5.880% | 0.290 | no |
| Largest changes | 3 | 5.803% | 0.120 | yes |
| Largest changes | 4 | 5.818% | 0.166 | no |
| Largest changes | 5 | 5.793% | 0.120 | yes |
| Largest changes | 6 | 5.796% | 0.106 | no |
| Largest changes | 7 | 5.784% | 0.037 | yes |
| Largest changes | 8 | 5.785% | 0.056 | no |
| Largest changes | 9 | 5.782% | 0.021 | yes |
| Largest changes | 10 | 5.782% | 0.020 | yes |
