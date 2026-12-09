# Each passer's share of assisted points within one dribble: results

**Generated:** 2026-12-09 20:54 UTC  
**Script:** `scripts/analysis/passer_dribble_share.py`  
**Plan:** `docs/filling_every_cell_plan.md`, 2b

NBA.com's potential assists count only passes followed by a shot within one dribble, but its assisted points count every assist, so we multiply each passer's assisted points by the league share of assisted points on shots within one dribble (PCT_AST_PTS_IN_PA). Here we test using each passer's own share. A shot whose play-by-play description has a dribble word (pullup, stepback, driving, fadeaway, turnaround, floating; spaces and hyphens ignored) counts as after a dribble. Descriptions only roughly track dribbles, so we use each passer's share divided by the league's (his ratio), times PCT_AST_PTS_IN_PA, never above 1.

## Arena effects

How often each arena's scorekeepers write a dribble word on assisted shots, against the league (1 = average), with each team's own style taken out: every team plays in every arena, so the two can be told apart. A passer's share is compared with what the arenas he played in would record for an average team. Neutral-site games form one group, and the 2019-20 restart in Orlando another.

| Season | Lowest | Highest | Spread (SD) |
|---|---|---|---|
| 2013-14 | MIL 0.12 | GSW 5.40 | 0.91 |
| 2014-15 | MIL 0.11 | GSW 4.90 | 0.84 |
| 2015-16 | PHX 0.32 | GSW 3.26 | 0.53 |
| 2016-17 | PHX 0.35 | GSW 2.62 | 0.46 |
| 2017-18 | CHA 0.52 | GSW 1.76 | 0.28 |
| 2018-19 | SAC 0.66 | GSW 1.77 | 0.22 |
| 2019-20 | SAC 0.68 | GSW 1.49 | 0.17 |
| 2020-21 | CHA 0.75 | GSW 1.47 | 0.14 |
| 2021-22 | CHA 0.81 | UTA 1.15 | 0.09 |
| 2022-23 | MIA 0.90 | LAL 1.12 | 0.06 |
| 2023-24 | UTA 0.87 | DEN 1.13 | 0.06 |
| 2024-25 | PHX 0.86 | BOS 1.15 | 0.07 |
| 2025-26 | MIL 0.87 | LAL 1.17 | 0.07 |
| 2026-27 | CLE 0.81 | POR 1.21 | 0.10 |

## Each season on its own

One half of each passer's games (odd / even) predicts the other half, both ways round; passers with 25+ assisted makes in each half. A season uses passers' own shares if the padded ratio, at the padding chosen below, beats the league value there by more than 0.3%; otherwise every passer gets the league value. Correlation is between the two halves' unpadded shares.

| Season | League share without a dribble word | Passers | Halves agree (correlation) | Gain over league value at K | Uses own shares |
|---|---|---|---|---|---|
| 2013-14 | 0.874 | 264 | 0.05 | -5.1% | No |
| 2014-15 | 0.866 | 281 | 0.18 | -0.1% | No |
| 2015-16 | 0.834 | 288 | 0.28 | 3.4% | Yes |
| 2016-17 | 0.834 | 284 | 0.30 | 4.3% | Yes |
| 2017-18 | 0.806 | 296 | 0.27 | 3.8% | Yes |
| 2018-19 | 0.765 | 310 | 0.55 | 14.7% | Yes |
| 2019-20 | 0.763 | 270 | 0.46 | 11.0% | Yes |
| 2020-21 | 0.756 | 288 | 0.57 | 15.0% | Yes |
| 2021-22 | 0.756 | 311 | 0.47 | 11.5% | Yes |
| 2022-23 | 0.734 | 307 | 0.52 | 14.7% | Yes |
| 2023-24 | 0.717 | 311 | 0.60 | 17.6% | Yes |
| 2024-25 | 0.720 | 337 | 0.55 | 15.4% | Yes |
| 2025-26 | 0.713 | 352 | 0.52 | 14.5% | Yes |
| 2026-27 | 0.710 | 110 | 0.41 | 9.6% | Yes |

## Padding, year over year

Each passer's ratio in a season predicted from the season before; passers with 50+ assisted makes in both seasons, seasons that use own shares (2,657 passer-seasons). K is in assisted points. His factor uses only this season's passes, as padded PPPA does: we estimate how many of this season's assisted points came within one dribble, and earlier seasons had other teammates.

For reference, predicting from his three earlier seasons (weights 1, 0.7, 0.5) gives a best RMSE of 0.0725, against 0.0753 from one.

| K | RMSE | Over the best | SD of padded ratio |
|---|---|---|---|
| 0 | 0.0842 | 11.72% | 0.083 |
| 25 | 0.0810 | 7.51% | 0.076 |
| 50 | 0.0789 | 4.79% | 0.070 |
| 100 | 0.0767 | 1.80% | 0.061 |
| 150 | 0.0757 | 0.49% | 0.055 |
| 200 | 0.0753 | 0.00% | 0.050 |
| 300 | 0.0754 | 0.09% | 0.043 |
| 400 | 0.0759 | 0.72% | 0.038 |
| 500 | 0.0765 | 1.49% | 0.034 |
| 750 | 0.0779 | 3.37% | 0.027 |
| 1,000 | 0.0790 | 4.91% | 0.023 |
| 1,500 | 0.0807 | 7.13% | 0.017 |
| 2,000 | 0.0818 | 8.63% | 0.014 |
| 3,000 | 0.0832 | 10.49% | 0.010 |
| 5,000 | 0.0846 | 12.36% | 0.007 |
| 10,000 | 0.0859 | 14.05% | 0.004 |
| league value | 0.0875 | 16.09% | 0.000 |

**K chosen: 200** (least within 0.3% of the best; equal range 200-300).

Leave-recent-out: K chosen on the seasons before 2023-24 is 300; on the last three seasons the chosen K is 0.00% over their best. Leave-one-season-out: K chosen ranges 200-200.
