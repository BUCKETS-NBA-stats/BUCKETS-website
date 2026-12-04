# Volume credit options — results

**Generated:** 2026-12-04 07:28 UTC  
**Script:** `scripts/analysis/volume_credit_options.py`  
**Plan step:** 5 follow-up, `docs/2026-12-03_baseline_refinement_plan.md`; shares from `docs/credit_curve_results.md`

**Rule:** zero PC is what the possessions would have been worth anyway. Every play earns the player's share s of (play-type average − half court), measured against expected volume, so a player at expected volume and average efficiency gets 0:

    PC = n·(p − avg) + s·(n − E)·(avg − HC)

E is the expected number of plays. Two versions are compared:

- **New, vs league-average volume:** E = league plays per possession × the player's possessions.
- **New, vs expected for position:** E = expected volume for his position from step 3, rescaled per season and play type so the totals add up to the league's plays (scale factors 0.97–1.00).
- Below E the volume part is negative. A player with no row for a play type usually counts as n = 0 (NBA.com drops rows under 10 possessions). The missing row is treated as unknown instead, with no deduction, when E is 20 or more and his unrecorded possessions (used possessions minus those in his play-type rows) are at least E: then the plays probably happened and NBA.com lost the row (506 qualified player-season play types).
- **Adjustment for gaps in the play-type data:** E is scaled down by the share of the player's used possessions (FGA + 0.44 FTA + TOV) that appear in the 11 play types, relative to the season's median, capped at 1. 7% of qualified player-seasons are below 0.8, mostly mid-season trades with partial rows. Without it those players lose credit for plays the data never recorded (shown as "no data-gap adjustment" below).
- Also compared: (i) credit only above expected for his position, and (ii) credit on every play with no zero point.

**Shares used (method 2):** Spot-Up 0.79, Off-Screen 0.65, Handoff 0.57, Roll and Pop 0.53, Open Rim (cut) 0.75, Putbacks 0.90, Transition 0.80

## 1. Change in the league total vs current, per 100 team possessions

"No volume credit" (every play judged against its own average) is shown because both new versions equal it at league level: their volume part sums to zero.

| Play type | No volume credit | (i) Credit above expected only | (ii) Credit every play, no zero point | New, vs league-average volume | New, vs expected for position |
|---|---|---|---|---|---|
| Spot-Up | +0.00 | +0.28 | +1.80 | -0.00 | -0.00 |
| Off-Screen | +0.00 | +0.08 | +0.20 | -0.00 | -0.00 |
| Handoff | +0.00 | +0.02 | +0.09 | -0.00 | -0.00 |
| Roll and Pop | +0.00 | +0.13 | +0.58 | -0.00 | +0.00 |
| Open Rim (cut) | +0.00 | +0.45 | +1.96 | +0.00 | -0.00 |
| Putbacks | -1.01 | -0.79 | -0.10 | -1.01 | -1.01 |
| Transition | -1.72 | -1.22 | +1.56 | -1.72 | -1.72 |
| **All seven** | -2.73 | -1.04 | +6.09 | -2.73 | -2.73 |

## 2. Size of the change per qualified player, Total PC/75

| Comparison | Mean |Δ| | 90th pct |Δ| | Max |Δ| |
|---|---|---|---|
| Current → (i) Credit above expected only | 0.20 | 0.42 | 0.91 |
| Current → (ii) Credit every play, no zero point | 0.93 | 1.40 | 2.22 |
| Current → New, vs league-average volume | 0.44 | 0.78 | 1.26 |
| Current → New, vs expected for position | 0.42 | 0.67 | 1.50 |
| (i) Credit above expected only → New, vs expected for position | 0.28 | 0.50 | 1.09 |
| New, vs expected for position → New, vs league-average volume | 0.20 | 0.42 | 0.89 |
| Current → New, vs expected for position, no data-gap adjustment | 0.44 | 0.71 | 1.78 |

## 3. Examples, this play type only (PC/g change vs current)

| Player | Season | Play type | Plays | E, league average | E, for position | (i) Credit above expected only | (ii) Credit every play, no zero point | New, vs league-average volume | New, vs expected for position |
|---|---|---|---|---|---|---|---|---|---|
| Klay Thompson | 2015-16 | Off-Screen | 485 | 65 | 111 | +0.27 | +0.35 | +0.30 | +0.27 |
| JJ Redick | 2015-16 | Off-Screen | 390 | 49 | 82 | +0.24 | +0.30 | +0.26 | +0.24 |
| Andre Drummond | 2015-16 | Putbacks | 339 | 61 | 167 | -0.44 | -0.09 | -0.22 | -0.45 |
| Karl-Anthony Towns | 2015-16 | Putbacks | 162 | 61 | 164 | -0.39 | -0.04 | -0.17 | -0.39 |
| Brook Lopez | 2018-19 | Putbacks | 18 | 57 | 153 | -0.04 | -0.00 | -0.11 | -0.30 |
| Russell Westbrook | 2016-17 | Transition | 802 | 264 | 369 | -0.63 | -0.00 | -0.47 | -0.65 |
| Giannis Antetokounmpo | 2021-22 | Transition | 637 | 234 | 184 | -0.32 | +0.04 | -0.43 | -0.33 |
| Rudy Gobert | 2018-19 | Open Rim (cut) | 280 | 82 | 196 | +0.31 | +0.96 | +0.68 | +0.29 |
| Joakim Noah | 2013-14 | Open Rim (cut) | 207 | 90 | 217 | +0.00 | +0.69 | +0.39 | -0.03 |
| Buddy Hield | 2022-23 | Spot-Up | 336 | 270 | 343 | +0.00 | +0.29 | +0.06 | -0.01 |

## 4. Outliers: biggest changes vs current, qualified players, Total PC/g

Ranked by the larger change of the two new versions in this play type. Range = the new version with the 5th and 95th percentile share.

**Spot-Up**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Chris Bosh | 2013-14 | 4.94 | 0.25 | 0.59 | 0.47 | 0.45–0.49 | 0.59 | 0.56–0.62 |
| DeMarcus Cousins | 2017-18 | 5.00 | 0.26 | 0.59 | 0.42 | 0.41–0.44 | 0.58 | 0.55–0.61 |
| Trae Young | 2023-24 | 1.00 | 3.47 | 3.47 | 3.18 | 3.15–3.20 | 3.21 | 3.19–3.24 |
| Jaren Jackson Jr. | 2023-24 | 4.98 | -0.08 | 0.24 | 0.08 | 0.07–0.10 | 0.22 | 0.19–0.24 |
| Rudy Gobert | 2024-25 | 5.00 | 0.55 | 0.55 | 0.26 | 0.24–0.29 | 0.42 | 0.41–0.43 |
| Bam Adebayo | 2025-26 | 4.79 | 0.40 | 0.70 | 0.60 | 0.58–0.62 | 0.69 | 0.67–0.72 |
| DeAndre Jordan | 2014-15 | 5.00 | 0.54 | 0.54 | 0.25 | 0.23–0.28 | 0.41 | 0.40–0.42 |
| Henry Walker | 2014-15 | 3.36 | -1.39 | -1.18 | -1.11 | -1.13–-1.08 | -1.16 | -1.18–-1.14 |
| Jaren Jackson Jr. | 2024-25 | 4.54 | 1.29 | 1.58 | 1.53 | 1.51–1.55 | 1.57 | 1.54–1.59 |
| Ivica Zubac | 2024-25 | 5.00 | 1.62 | 1.62 | 1.35 | 1.32–1.37 | 1.51 | 1.50–1.52 |

**Off-Screen**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Klay Thompson | 2017-18 | 1.98 | 1.54 | 1.86 | 1.89 | 1.84–1.95 | 1.85 | 1.80–1.91 |
| Klay Thompson | 2015-16 | 2.20 | 2.59 | 2.87 | 2.90 | 2.85–2.95 | 2.86 | 2.82–2.91 |
| Klay Thompson | 2018-19 | 2.08 | 1.41 | 1.66 | 1.68 | 1.64–1.72 | 1.65 | 1.62–1.69 |
| JJ Redick | 2015-16 | 1.96 | 2.38 | 2.62 | 2.64 | 2.60–2.69 | 2.62 | 2.58–2.66 |
| Klay Thompson | 2016-17 | 2.25 | 1.95 | 2.18 | 2.21 | 2.17–2.25 | 2.18 | 2.14–2.22 |
| Klay Thompson | 2023-24 | 2.82 | -0.57 | -0.33 | -0.32 | -0.36–-0.28 | -0.34 | -0.37–-0.30 |
| Stephen Curry | 2017-18 | 1.01 | 6.42 | 6.65 | 6.63 | 6.59–6.66 | 6.65 | 6.61–6.68 |
| Stephen Curry | 2020-21 | 1.00 | 6.78 | 6.97 | 6.96 | 6.93–6.99 | 6.97 | 6.94–7.00 |
| Kevin Martin | 2014-15 | 2.08 | 1.62 | 1.78 | 1.80 | 1.77–1.83 | 1.78 | 1.75–1.81 |
| Stephen Curry | 2018-19 | 1.02 | 5.64 | 5.82 | 5.81 | 5.78–5.83 | 5.82 | 5.79–5.85 |

**Handoff**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Avery Bradley | 2017-18 | 2.01 | -2.74 | -2.66 | -2.65 | -2.66–-2.64 | -2.66 | -2.67–-2.65 |
| Zach LaVine | 2016-17 | 2.01 | 2.06 | 2.14 | 2.15 | 2.14–2.17 | 2.14 | 2.12–2.15 |
| JJ Redick | 2018-19 | 2.04 | 1.78 | 1.85 | 1.86 | 1.84–1.87 | 1.85 | 1.84–1.86 |
| Bradley Beal | 2013-14 | 1.93 | 0.61 | 0.68 | 0.69 | 0.68–0.70 | 0.68 | 0.67–0.69 |
| Isaiah Thomas | 2016-17 | 1.00 | 6.56 | 6.62 | 6.62 | 6.61–6.64 | 6.62 | 6.61–6.63 |
| JJ Redick | 2016-17 | 1.88 | 0.69 | 0.74 | 0.75 | 0.74–0.76 | 0.74 | 0.73–0.75 |
| JJ Redick | 2017-18 | 2.00 | 2.02 | 2.07 | 2.08 | 2.07–2.09 | 2.07 | 2.06–2.08 |
| Wayne Ellington | 2017-18 | 2.08 | 0.18 | 0.23 | 0.24 | 0.23–0.25 | 0.23 | 0.22–0.24 |
| Gary Harris | 2017-18 | 1.94 | 1.76 | 1.81 | 1.82 | 1.81–1.83 | 1.81 | 1.80–1.82 |
| Jamal Murray | 2020-21 | 1.58 | 2.88 | 2.93 | 2.94 | 2.93–2.95 | 2.93 | 2.92–2.94 |

**Roll and Pop**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Nikola Vučević | 2023-24 | 4.92 | -0.63 | -0.17 | 0.01 | -0.10–0.11 | -0.19 | -0.27–-0.13 |
| Joel Embiid | 2022-23 | 5.00 | 4.31 | 4.73 | 4.94 | 4.83–5.04 | 4.72 | 4.65–4.78 |
| Nikola Vučević | 2021-22 | 5.00 | -1.51 | -1.12 | -0.89 | -1.00–-0.80 | -1.13 | -1.19–-1.07 |
| Domantas Sabonis | 2019-20 | 4.47 | 0.50 | 0.89 | 1.00 | 0.91–1.08 | 0.88 | 0.81–0.94 |
| Alperen Sengun | 2023-24 | 5.00 | 1.18 | 1.47 | 1.67 | 1.59–1.74 | 1.46 | 1.41–1.51 |
| Nikola Vučević | 2020-21 | 5.00 | 0.94 | 1.22 | 1.42 | 1.34–1.49 | 1.20 | 1.16–1.24 |
| Nikola Vučević | 2019-20 | 5.00 | 0.56 | 0.81 | 1.03 | 0.95–1.11 | 0.80 | 0.76–0.84 |
| Deandre Ayton | 2022-23 | 5.00 | -0.17 | 0.10 | 0.28 | 0.21–0.35 | 0.09 | 0.04–0.13 |
| LaMarcus Aldridge | 2020-21 | 4.98 | -1.31 | -1.02 | -0.86 | -0.94–-0.79 | -1.01 | -1.06–-0.96 |
| John Collins | 2019-20 | 4.47 | 1.60 | 1.93 | 2.05 | 1.97–2.12 | 1.93 | 1.87–1.98 |

**Open Rim (cut)**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Jarrett Allen | 2023-24 | 4.99 | 0.13 | 0.90 | 1.14 | 1.04–1.24 | 0.76 | 0.70–0.82 |
| Clint Capela | 2019-20 | 5.00 | -1.15 | -0.52 | -0.15 | -0.25–-0.05 | -0.55 | -0.61–-0.49 |
| Jarrett Allen | 2025-26 | 5.00 | 0.38 | 0.96 | 1.24 | 1.16–1.33 | 0.91 | 0.86–0.97 |
| Jarrett Allen | 2021-22 | 5.00 | 1.10 | 1.57 | 1.93 | 1.85–2.01 | 1.55 | 1.50–1.59 |
| Evan Mobley | 2023-24 | 4.46 | 0.06 | 0.73 | 0.87 | 0.79–0.95 | 0.73 | 0.66–0.79 |
| Clint Capela | 2018-19 | 5.00 | 0.51 | 0.94 | 1.31 | 1.24–1.40 | 0.92 | 0.88–0.96 |
| Isaiah Hartenstein | 2024-25 | 5.00 | -0.44 | 0.07 | 0.36 | 0.28–0.44 | 0.03 | -0.01–0.08 |
| Amen Thompson | 2025-26 | 1.18 | 1.82 | 2.62 | 2.42 | 2.36–2.48 | 2.62 | 2.54–2.70 |
| Marcin Gortat | 2015-16 | 5.00 | -0.66 | -0.23 | 0.13 | 0.06–0.21 | -0.25 | -0.29–-0.21 |
| Zion Williamson | 2019-20 | 4.08 | 0.67 | 1.39 | 1.45 | 1.37–1.53 | 1.38 | 1.32–1.46 |

**Putbacks**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| DeAndre Jordan | 2014-15 | 5.00 | 0.54 | 0.02 | 0.30 | 0.26–0.34 | 0.01 | -0.00–0.02 |
| DeMarcus Cousins | 2014-15 | 4.99 | 1.20 | 0.68 | 0.96 | 0.92–1.00 | 0.67 | 0.66–0.68 |
| Andre Drummond | 2014-15 | 5.00 | -0.89 | -1.39 | -1.15 | -1.23–-1.06 | -1.40 | -1.46–-1.34 |
| Nikola Vučević | 2014-15 | 4.89 | 1.35 | 0.88 | 1.13 | 1.09–1.16 | 0.87 | 0.87–0.88 |
| Andre Drummond | 2013-14 | 5.00 | -0.03 | -0.50 | -0.27 | -0.34–-0.19 | -0.51 | -0.56–-0.47 |
| DeAndre Jordan | 2013-14 | 4.99 | -0.38 | -0.82 | -0.59 | -0.61–-0.56 | -0.85 | -0.85–-0.85 |
| Tyson Chandler | 2014-15 | 5.00 | 0.19 | -0.24 | -0.00 | -0.03–0.02 | -0.27 | -0.27–-0.26 |
| Andre Drummond | 2017-18 | 5.00 | -1.20 | -1.64 | -1.43 | -1.50–-1.35 | -1.66 | -1.70–-1.61 |
| Joakim Noah | 2014-15 | 5.00 | -0.82 | -1.26 | -1.01 | -1.04–-0.98 | -1.27 | -1.27–-1.27 |
| Andre Drummond | 2015-16 | 5.00 | -1.40 | -1.84 | -1.62 | -1.69–-1.55 | -1.85 | -1.89–-1.81 |

**Transition**

| Player | Season | Pos. | Now | (i) Credit above expected only | New, vs league-average volume | Range | New, vs expected for position | Range |
|---|---|---|---|---|---|---|---|---|
| Russell Westbrook | 2014-15 | 1.31 | 4.46 | 3.64 | 3.81 | 3.68–3.93 | 3.63 | 3.51–3.72 |
| John Wall | 2013-14 | 1.00 | 3.58 | 2.80 | 3.05 | 2.97–3.12 | 2.77 | 2.72–2.82 |
| Stephen Curry | 2013-14 | 1.00 | 5.77 | 5.02 | 5.28 | 5.22–5.33 | 5.00 | 4.96–5.03 |
| John Wall | 2014-15 | 1.06 | 3.88 | 3.13 | 3.36 | 3.27–3.43 | 3.11 | 3.05–3.16 |
| Russell Westbrook | 2015-16 | 1.06 | 4.99 | 4.28 | 4.48 | 4.38–4.56 | 4.26 | 4.19–4.32 |
| Ty Lawson | 2013-14 | 1.24 | 3.51 | 2.80 | 3.00 | 2.94–3.06 | 2.78 | 2.74–2.82 |
| Russell Westbrook | 2013-14 | 1.28 | 3.37 | 2.66 | 2.82 | 2.73–2.91 | 2.64 | 2.56–2.71 |
| Brandon Jennings | 2013-14 | 1.00 | 1.83 | 1.13 | 1.37 | 1.31–1.42 | 1.11 | 1.07–1.14 |
| John Wall | 2015-16 | 1.21 | 2.96 | 2.27 | 2.45 | 2.37–2.52 | 2.25 | 2.19–2.31 |
| Stephen Curry | 2014-15 | 1.00 | 7.51 | 6.82 | 7.05 | 6.99–7.11 | 6.80 | 6.76–6.84 |

## 5. Biggest overall changes, all seven play types, qualified players (Total PC/75)

**New, vs expected for position**

| Player | Season | Pos. | Now | After | Change |
|---|---|---|---|---|---|
| Mitchell Robinson | 2023-24 | 5.00 | -2.30 | -3.80 | -1.50 |
| Dewayne Dedmon | 2014-15 | 5.00 | -2.68 | -4.09 | -1.41 |
| Robert Sacre | 2014-15 | 5.00 | -1.72 | -3.09 | -1.37 |
| Andrew Bynum | 2013-14 | 5.00 | -2.40 | -3.75 | -1.34 |
| Steven Adams | 2013-14 | 4.99 | -2.99 | -4.31 | -1.33 |
| Furkan Aldemir | 2014-15 | 4.63 | -1.52 | -2.82 | -1.30 |
| Evan Mobley | 2023-24 | 4.46 | -0.21 | 0.46 | +0.68 |
| Gary Payton II | 2025-26 | 2.06 | 0.06 | 0.73 | +0.66 |
| Gary Payton II | 2024-25 | 1.78 | 0.49 | 0.99 | +0.50 |
| Zion Williamson | 2019-20 | 4.08 | 0.56 | 1.05 | +0.49 |
| Thanasis Antetokounmpo | 2021-22 | 3.00 | -1.59 | -1.15 | +0.44 |
| Zach Collins | 2023-24 | 4.73 | -1.96 | -1.51 | +0.44 |

**New, vs league-average volume**

| Player | Season | Pos. | Now | After | Change |
|---|---|---|---|---|---|
| Russell Westbrook | 2014-15 | 1.31 | 3.97 | 2.71 | -1.26 |
| John Wall | 2014-15 | 1.06 | 3.35 | 2.10 | -1.25 |
| John Wall | 2013-14 | 1.00 | 3.06 | 1.81 | -1.25 |
| Chris Paul | 2013-14 | 1.00 | 7.28 | 6.04 | -1.25 |
| Ty Lawson | 2013-14 | 1.24 | 2.91 | 1.68 | -1.23 |
| Ty Lawson | 2014-15 | 1.04 | 3.91 | 2.71 | -1.20 |
| Evan Mobley | 2023-24 | 4.46 | -0.21 | 0.81 | +1.02 |
| Jarrett Allen | 2023-24 | 4.99 | -0.14 | 0.68 | +0.82 |
| Omer Yurtseven | 2023-24 | 5.00 | -2.48 | -1.70 | +0.79 |
| Zach Collins | 2023-24 | 4.73 | -1.96 | -1.20 | +0.76 |
| Moritz Wagner | 2023-24 | 4.99 | 0.55 | 1.27 | +0.72 |
| Jarrett Allen | 2025-26 | 5.00 | 0.37 | 1.06 | +0.69 |

## 6. Average change by position, qualified players (Total PC/75)

| Band | Players | (i) Credit above expected only | (ii) Credit every play, no zero point | New, vs league-average volume | New, vs expected for position |
|---|---|---|---|---|---|
| Guards (1.0–2.33) | 1826 | -0.22 | +0.69 | -0.64 | -0.45 |
| Wings (2.33–3.67) | 1334 | -0.12 | +0.88 | -0.43 | -0.35 |
| Bigs (3.67–5.0) | 1928 | -0.07 | +1.20 | -0.14 | -0.41 |

## 7. Year-over-year stability (Total PC/75, Poss ≥ 600 both seasons)

| Version | Movers r | Stayers r |
|---|---|---|
| Current | 0.6150 | 0.7600 |
| No volume credit | 0.6213 | 0.7519 |
| (i) Credit above expected only | 0.6046 | 0.7507 |
| (ii) Credit every play, no zero point | 0.5671 | 0.7345 |
| New, vs league-average volume | 0.5678 | 0.7379 |
| New, vs expected for position | 0.5950 | 0.7527 |
| New, vs expected for position, no data-gap adjustment | 0.6016 | 0.7543 |

