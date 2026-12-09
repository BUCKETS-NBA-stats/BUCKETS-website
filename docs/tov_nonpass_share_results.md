# Non-pass share of turnovers by play type

Generated 2026-12-08 by `scripts/analysis/fit_tov_nonpass_share.py`.

3,780 player-seasons, 2013-14 to 2025-26, regular season, players with 40+ turnovers.
For each play type, the share of its NBA.com turnovers that are not bad passes, fitted so that
each player's play-type turnovers times these shares add up as closely as possible to his
non-pass turnovers from PBPStats (scaled to his play-type turnovers). Shares are kept between 0 and 1.

## Pooled fit

| Play type | Non-pass share | Bootstrap SE | 2013-14 to 2018-19 | 2019-20 to 2025-26 |
|---|---|---|---|---|
| ISO | 0.94 | 0.037 | 0.94 | 0.95 |
| PnR BH | 0.25 | 0.010 | 0.26 | 0.25 |
| Post-Up | 0.76 | 0.025 | 0.78 | 0.73 |
| Misc | 0.41 | 0.013 | 0.40 | 0.42 |
| Roll/Pop | 0.88 | 0.043 | 0.86 | 0.90 |
| Handoff | 0.64 | 0.043 | 0.65 | 0.60 |
| Spot-Up | 0.71 | 0.020 | 0.70 | 0.71 |
| Off-Screen | 0.58 | 0.042 | 0.53 | 0.70 |
| Cut | 1.00 | 0.001 | 1.00 | 1.00 |
| Putbacks | 1.00 | 0.000 | 1.00 | 1.00 |
| Transition | 0.34 | 0.020 | 0.32 | 0.34 |

One league share for every play type: 0.51.

How well each set of shares predicts a player's non-pass share of his play-type turnovers
(root mean square error, players counted by turnovers):

- By play type: 0.093
- One league share: 0.132

## By season

| Season | n | ISO | PnR BH | Post-Up | Misc | Roll/Pop | Handoff | Spot-Up | Off-Screen | Cut | Putbacks | Transition |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2013-14 | 291 | 0.89 | 0.25 | 0.79 | 0.42 | 0.95 | 0.60 | 0.58 | 0.65 | 1.00 | 1.00 | 0.45 |
| 2014-15 | 302 | 0.70 | 0.33 | 0.86 | 0.42 | 0.65 | 0.34 | 0.80 | 0.59 | 1.00 | 1.00 | 0.31 |
| 2015-16 | 305 | 0.98 | 0.25 | 0.70 | 0.39 | 0.87 | 0.89 | 0.72 | 0.59 | 1.00 | 1.00 | 0.22 |
| 2016-17 | 288 | 1.00 | 0.25 | 0.74 | 0.45 | 0.60 | 0.92 | 0.59 | 0.27 | 1.00 | 1.00 | 0.28 |
| 2017-18 | 283 | 1.00 | 0.26 | 0.73 | 0.38 | 1.00 | 0.71 | 0.79 | 0.40 | 1.00 | 1.00 | 0.31 |
| 2018-19 | 295 | 0.92 | 0.24 | 0.91 | 0.36 | 1.00 | 0.50 | 0.77 | 0.65 | 1.00 | 1.00 | 0.33 |
| 2019-20 | 273 | 1.00 | 0.27 | 0.75 | 0.45 | 0.86 | 0.77 | 0.80 | 0.45 | 1.00 | 1.00 | 0.29 |
| 2020-21 | 273 | 0.63 | 0.30 | 0.74 | 0.39 | 1.00 | 0.55 | 0.66 | 1.00 | 1.00 | 1.00 | 0.31 |
| 2021-22 | 296 | 0.92 | 0.23 | 0.69 | 0.36 | 1.00 | 0.54 | 0.66 | 0.72 | 1.00 | 1.00 | 0.37 |
| 2022-23 | 292 | 0.94 | 0.23 | 0.80 | 0.43 | 1.00 | 0.50 | 0.81 | 0.73 | 1.00 | 1.00 | 0.36 |
| 2023-24 | 278 | 1.00 | 0.19 | 0.73 | 0.53 | 0.81 | 0.52 | 0.62 | 0.66 | 0.74 | 0.84 | 0.44 |
| 2024-25 | 291 | 1.00 | 0.24 | 0.76 | 0.41 | 0.74 | 0.78 | 0.82 | 0.61 | 1.00 | 1.00 | 0.23 |
| 2025-26 | 313 | 0.79 | 0.34 | 0.82 | 0.41 | 0.83 | 0.45 | 0.76 | 0.72 | 0.83 | 1.00 | 0.34 |
