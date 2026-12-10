# Assisted rates by play type and kind of shot

Generated 2026-12-09 23:19 UTC by `scripts/analysis/fit_assisted_rates.py`. Seasons 2013-14 to 2025-26, 6,815 player-seasons.

Share of makes that are assisted, fitted over all players: his real assisted makes in each zone against his estimated makes by play type and cell (`shot_zones.player_grid`). Putbacks are 0 throughout.

## Rates

| Rate | Current table | Flat table | Lowest, leaving out one team | Highest, leaving out one team |
|---|---|---|---|---|
| Catch-and-shoot (every play type) | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: ISO, PnR Ball Handler, Misc | 0.00 | 0.00 | 0.00 | 0.00 |
| Pull-up: Post-Up | 0.09 | 0.11 | 0.08 | 0.10 |
| Pull-up: off-ball play types | 0.85 | 1.00 | 0.85 | 0.86 |
| Pull-up: Handoff | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: Transition | 0.49 | 0.34 | 0.48 | 0.50 |
| 0-10 ft: ISO | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: PnR Ball Handler | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: Post-Up | 0.45 | 0.49 | 0.44 | 0.45 |
| 0-10 ft: Misc | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: Roll/Pop | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Handoff | 0.36 | 0.34 | 0.31 | 0.40 |
| 0-10 ft: Spot-Up | 0.81 | 0.75 | 0.80 | 0.83 |
| 0-10 ft: Off-Screen | 0.95 | 0.92 | 0.92 | 0.97 |
| 0-10 ft: Cut | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Transition | 0.64 | 0.70 | 0.64 | 0.65 |

In the plan's layout (current table):

| Kind of shot | ISO, PnR Ball Handler | Post-Up, Misc | Roll/Pop, Handoff, Spot-Up, Off-Screen, Cut | Putbacks | Transition |
|---|---|---|---|---|---|
| Catch-and-shoot | 1.00 | 1.00 | 1.00 | 0 | 1.00 |
| Pull-up | 0.00 | 0.09, 0.00 | 0.85, 1.00, 0.85, 0.85, 0.85 | 0 | 0.49 |
| 0-10 ft | 0.00, 0.00 | 0.45, 0.00 | 1.00, 0.36, 0.81, 0.95, 1.00 | 0 | 0.64 |

## Handoff's pull-ups

Handoff pull-ups have a rate of their own: 1.00, against 0.85 for other off-ball pull-ups. With one rate for all off-ball pull-ups it would be 0.90.

## How many seasons to use

Fit on the seasons up to and including one season (weights 1.0, 0.7, 0.5, most recent first); predict the next season's assisted makes by zone, for next seasons 2016-17 to 2025-26. Error: weighted squared error, as in the fit. Misplaced: as below, averaged over those seasons. We use the fewest seasons within 0.3% of the lowest error: 2.

| Seasons | Error | vs lowest | Assisted misplaced | Unassisted misplaced |
|---|---|---|---|---|
| 1 | 7152.1 | +1.5% | 4.9% | 4.8% |
| 2 | 7053.7 | +0.1% | 4.9% | 4.8% |
| 3 | 7049.2 | +0.0% | 4.9% | 4.8% |

## Rates used for each season (that season and the 1 before it, current table)

| Rate | 2013-14 | 2014-15 | 2015-16 | 2016-17 | 2017-18 | 2018-19 | 2019-20 | 2020-21 | 2021-22 | 2022-23 | 2023-24 | 2024-25 | 2025-26 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Catch-and-shoot (every play type) | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 0.99 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: ISO, PnR Ball Handler, Misc | 0.01 | 0.01 | 0.01 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.02 | 0.04 | 0.03 |
| Pull-up: Post-Up | 0.00 | 0.00 | 0.06 | 0.08 | 0.11 | 0.16 | 0.18 | 0.16 | 0.18 | 0.23 | 0.25 | 0.17 | 0.11 |
| Pull-up: off-ball play types | 0.87 | 0.91 | 0.87 | 0.82 | 0.81 | 0.83 | 0.86 | 0.88 | 0.83 | 0.83 | 0.87 | 0.89 | 0.88 |
| Pull-up: Handoff | 0.95 | 0.90 | 0.93 | 0.96 | 0.94 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: Transition | 0.15 | 0.10 | 0.06 | 0.17 | 0.30 | 0.44 | 0.31 | 0.30 | 0.55 | 0.55 | 0.58 | 0.61 | 0.65 |
| 0-10 ft: ISO | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: PnR Ball Handler | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: Post-Up | 0.45 | 0.46 | 0.45 | 0.42 | 0.42 | 0.45 | 0.42 | 0.39 | 0.45 | 0.49 | 0.52 | 0.54 | 0.52 |
| 0-10 ft: Misc | 0.85 | 0.55 | 0.26 | 0.17 | 0.11 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.24 | 0.47 |
| 0-10 ft: Roll/Pop | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Handoff | 0.26 | 0.15 | 0.00 | 0.09 | 0.26 | 0.50 | 0.60 | 0.52 | 0.30 | 0.33 | 0.49 | 0.48 | 0.41 |
| 0-10 ft: Spot-Up | 0.43 | 0.48 | 0.53 | 0.56 | 0.64 | 0.74 | 0.74 | 0.78 | 0.83 | 0.84 | 0.89 | 0.87 | 0.79 |
| 0-10 ft: Off-Screen | 0.77 | 1.00 | 1.00 | 1.00 | 0.99 | 0.95 | 0.95 | 0.98 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Cut | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Transition | 0.64 | 0.64 | 0.66 | 0.65 | 0.62 | 0.62 | 0.57 | 0.59 | 0.66 | 0.65 | 0.65 | 0.68 | 0.69 |

## Each season on its own (current table)

| Rate | 2013-14 | 2014-15 | 2015-16 | 2016-17 | 2017-18 | 2018-19 | 2019-20 | 2020-21 | 2021-22 | 2022-23 | 2023-24 | 2024-25 | 2025-26 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Catch-and-shoot (every play type) | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 0.96 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: ISO, PnR Ball Handler, Misc | 0.01 | 0.00 | 0.01 | 0.00 | 0.01 | 0.00 | 0.00 | 0.01 | 0.00 | 0.00 | 0.05 | 0.03 | 0.03 |
| Pull-up: Post-Up | 0.00 | 0.00 | 0.11 | 0.05 | 0.14 | 0.19 | 0.15 | 0.15 | 0.19 | 0.26 | 0.24 | 0.11 | 0.11 |
| Pull-up: off-ball play types | 0.87 | 0.93 | 0.83 | 0.81 | 0.81 | 0.87 | 0.86 | 0.87 | 0.80 | 0.85 | 0.89 | 0.88 | 0.88 |
| Pull-up: Handoff | 0.95 | 0.89 | 0.97 | 0.94 | 0.92 | 1.00 | 0.96 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| Pull-up: Transition | 0.15 | 0.06 | 0.05 | 0.24 | 0.32 | 0.50 | 0.28 | 0.45 | 0.59 | 0.52 | 0.59 | 0.63 | 0.66 |
| 0-10 ft: ISO | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: PnR Ball Handler | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| 0-10 ft: Post-Up | 0.45 | 0.46 | 0.43 | 0.42 | 0.42 | 0.46 | 0.35 | 0.42 | 0.48 | 0.50 | 0.53 | 0.54 | 0.50 |
| 0-10 ft: Misc | 0.85 | 0.35 | 0.21 | 0.11 | 0.12 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.24 | 0.26 | 0.58 |
| 0-10 ft: Roll/Pop | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Handoff | 0.26 | 0.12 | 0.00 | 0.21 | 0.28 | 0.58 | 0.60 | 0.47 | 0.19 | 0.43 | 0.54 | 0.44 | 0.37 |
| 0-10 ft: Spot-Up | 0.43 | 0.53 | 0.53 | 0.58 | 0.68 | 0.77 | 0.75 | 0.79 | 0.86 | 0.83 | 0.92 | 0.83 | 0.77 |
| 0-10 ft: Off-Screen | 0.77 | 1.00 | 1.00 | 1.00 | 0.95 | 0.97 | 0.92 | 1.00 | 0.95 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Cut | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 | 1.00 |
| 0-10 ft: Transition | 0.64 | 0.64 | 0.67 | 0.63 | 0.61 | 0.64 | 0.52 | 0.64 | 0.66 | 0.64 | 0.66 | 0.69 | 0.68 |

## How well each way of counting explains assisted makes by zone

Players with 100+ assisted and 100+ unassisted makes; share of each group's makes placed in the wrong zone (lower is better).

| Way of counting | Assisted | Unassisted |
|---|---|---|
| Current check (assisted-type play types count as assisted) | 7.8% | 8.4% |
| Rates by play type and kind (this fit) | 5.1% | 4.9% |
| One rate per play type, twos and threes (no kinds) | 5.2% | 5.1% |

## One rate per play type (no table), for comparison

| Play type | Twos | Threes |
|---|---|---|
| ISO | 0.00 | 0.00 |
| PnR Ball Handler | 0.00 | 0.00 |
| Post-Up | 0.42 | 1.00 |
| Misc | 0.00 | 0.30 |
| Roll/Pop | 1.00 | 1.00 |
| Handoff | 0.57 | 1.00 |
| Spot-Up | 0.91 | 1.00 |
| Off-Screen | 1.00 | 1.00 |
| Cut | 1.00 | 1.00 |
| Putbacks | 0.00 | 0.00 |
| Transition | 0.58 | 0.92 |
