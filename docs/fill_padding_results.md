# Padding for expected plays in the play-type fill: results

**Generated:** 2026-12-09 19:15 UTC  
**Script:** `scripts/analysis/fill_expected_rates.py`  
**Used in:** `scripts/stage/fill_playtypes.py` (config FILL_PADDING_POSS), `docs/filling_every_cell_plan.md` 1a

Where NBA.com doesn't list a player's play type, staging starts the cell at his expected plays: his rate per possession from earlier seasons, padded toward the rate for his position with K possessions, times his possessions. K is chosen the way PADDING_VOLUME (PPPA) was: predict each player's rate in a season from earlier seasons, take the RMSE across players (each counted once), and choose the least K whose RMSE is within 0.3% of the best, to keep as much real difference between players as the accuracy allows.

**Players:** 600+ possessions in the season predicted and the season before, one team in the season predicted, 2014-15 to 2025-26 predicted. Rates are plays per 100 possessions; a missing NBA.com row counts as zero plays (under 10).

## How many earlier seasons

Best RMSE with one earlier season; two (weights 1, 0.7); three (1, 0.7, 0.5). More seasons are used only when their best RMSE beats one season's by more than 0.3%.

| Play type | 1 season | 2 seasons | 3 seasons | Used |
|---|---|---|---|---|
| ISO | 0.792 | 0.810 | 0.837 | 1 |
| PnR Ball Handler | 1.620 | 1.651 | 1.674 | 1 |
| Roll/Pop | 0.850 | 0.855 | 0.862 | 1 |
| Post-Up | 0.880 | 0.887 | 0.903 | 1 |
| Spot-Up | 1.567 | 1.547 | 1.544 | 3 |
| Handoff | 0.592 | 0.597 | 0.604 | 1 |
| Cut | 0.784 | 0.774 | 0.772 | 3 |
| Off-Screen | 0.681 | 0.685 | 0.691 | 1 |
| Putbacks | 0.596 | 0.578 | 0.573 | 3 |
| Misc | 0.461 | 0.452 | 0.449 | 3 |
| Transition | 1.092 | 1.064 | 1.059 | 3 |

## Padding

| Play type | Players | K chosen | Equal range (within 0.3%) | Best K | RMSE, no padding | RMSE at K | SD, no padding | SD at K | SD at best K |
|---|---|---|---|---|---|---|---|---|---|
| ISO | 3,334 | 200 | 200-400 | 300 | 0.811 | 0.794 | 1.70 | 1.61 | 1.57 |
| PnR Ball Handler | 3,334 | 400 | 400-750 | 600 | 1.702 | 1.624 | 4.10 | 3.90 | 3.84 |
| Roll/Pop | 3,334 | 1,500 | 1,500-2,000 | 2,000 | 0.977 | 0.850 | 1.98 | 1.81 | 1.78 |
| Post-Up | 3,334 | 500 | 500-750 | 600 | 0.937 | 0.880 | 2.16 | 1.97 | 1.94 |
| Spot-Up | 3,334 | 1,500 | 1,500-2,500 | 2,000 | 1.695 | 1.547 | 2.19 | 1.82 | 1.76 |
| Handoff | 3,334 | 1,000 | 1,000-1,500 | 1,250 | 0.654 | 0.594 | 0.97 | 0.84 | 0.82 |
| Cut | 3,334 | 1,250 | 1,250-2,000 | 1,500 | 0.834 | 0.773 | 1.42 | 1.30 | 1.28 |
| Off-Screen | 3,334 | 600 | 600-1,000 | 750 | 0.728 | 0.683 | 1.22 | 1.06 | 1.03 |
| Putbacks | 3,334 | 1,000 | 1,000-1,500 | 1,250 | 0.618 | 0.574 | 1.23 | 1.15 | 1.13 |
| Misc | 3,334 | 2,000 | 2,000-4,000 | 3,000 | 0.506 | 0.450 | 0.56 | 0.44 | 0.41 |
| Transition | 3,334 | 1,000 | 1,000-1,500 | 1,250 | 1.138 | 1.061 | 1.59 | 1.40 | 1.38 |

SD is the spread of the padded rates across players (plays per 100 possessions).

## Checks

Leave-recent-out: K chosen on the seasons before the last 3, and the best K on the last 3; the excess is the chosen K's RMSE over the best on the last seasons. Leave-one-season-out: the range of K chosen with each season left out, and the chosen K's average excess RMSE on the season left out.

| Play type | K chosen | Earlier seasons' K | Last seasons' best K | Excess on last seasons | Leave-one-out K range | Leave-one-out excess |
|---|---|---|---|---|---|---|
| ISO | 200 | 200 | 300 | 0.33% | 200-200 | 0.73% |
| PnR Ball Handler | 400 | 500 | 500 | 0.04% | 400-500 | 0.63% |
| Roll/Pop | 1,500 | 1,500 | 1,500 | 0.00% | 1,250-1,500 | 0.81% |
| Post-Up | 500 | 500 | 300 | 0.69% | 400-500 | 1.43% |
| Spot-Up | 1,500 | 1,000 | 5,000 | 2.60% | 1,250-2,000 | 1.03% |
| Handoff | 1,000 | 1,250 | 1,000 | 0.00% | 1,000-1,250 | 1.12% |
| Cut | 1,250 | 1,250 | 2,000 | 0.47% | 1,250-1,250 | 0.38% |
| Off-Screen | 600 | 600 | 1,000 | 0.53% | 600-750 | 0.54% |
| Putbacks | 1,000 | 1,000 | 1,500 | 0.25% | 1,000-1,000 | 0.37% |
| Misc | 2,000 | 2,000 | 5,000 | 1.53% | 2,000-2,500 | 0.58% |
| Transition | 1,000 | 750 | 2,500 | 1.60% | 750-1,250 | 0.68% |

The leave-one-out excess is measured against each season's own best K, which follows that season's noise, so it sits above 0.3% even for a well-chosen K. Spot-Up's last seasons favor much more padding (best K 5,000) because of 2023-24: NBA.com has no spot-up row for 87 one-team players with 600+ possessions that season (20-45 in other seasons), and a missing row counts as zero plays here, so those players' real rates look like zero.
