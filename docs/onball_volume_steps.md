# On-ball volume: from today's Floor raising PC to the proposed approach, step by step

**Generated:** 2026-12-06 23:59 UTC  
**Script:** `scripts/analysis/onball_volume_steps.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 9; results in `docs/onball_volume_results.md`

Every step uses the same idea. We line up player-seasons from the least to the most valuable on-ball option, scale the line to a team's on-ball load, and add up how far each play falls below the baseline. A player's volume part is that sum at his volume minus the sum at the anchor. Each step changes one thing. Players are 2024-25 qualified players (Poss ≥ 600); figures are PC per 75 possessions.

## Steps

- **0. Today.** Floor raising PC/75 as shipped.
- **1. Refit on the April data.** Check: today's method on the data the coefficients came from (April 2026). Refit 0.168 + 0.233·N -0.00358·N², against the pipeline's 0.190 + 0.227·N -0.00317·N². As in the pipeline, the per-game formula is applied to per-75 volume and centred at the qualified average.
- **2. Refit on today's values.** Same method, refit on today's on-ball values, judged against the on-ball average: 0.141 + 0.148·N -0.00310·N². In April the typical on-ball play sat below the baseline then in force, and a curve built against too high a baseline credits every extra play with the difference.
- **3. Per game, converted to per 75.** Apply the per-game formula to per-game volume, centre per game, then convert the result to per 75 (× games × 75 ÷ possessions).
- **4. Exact curve.** Use the curve itself instead of a quadratic fitted to it.
- **5. Per 75 possessions.** Volume per 75 possessions, and a team's on-ball load per 75 (57.2) instead of per game (76.6). Options still weighted by plays per game.
- **6. Options counted by possessions.** Each player-season counts by its time on the court, not its plays per game.
- **7. All players.** Include every player-season with 50+ on-ball plays, not only 600+ possessions.
- **8. From the equal share.** Measure each player from the equal share (11.45 per 75) instead of centring at the qualified average.
- **9. Fraction due to him.** Only 93% of his extra or missing plays are due to him.
- **10. Actual passing points.** Rank by net value per on-ball play with actual passing points, not padded (the basis for luck removal).
- **11. Luck removed.** Rank by value with luck removed.
- **12. Centred.** Add +0.065 per 75 to every player so the volume part nets to zero across the league (each extra play earns less than each missing play costs, since the curve rises). This is the proposed approach.

## Average by on-ball volume

| Step | 0–5 | 5–10 | 10–15 | 15–20 | 20–25 | 25–30 | 30–+ | SD |
|---|---|---|---|---|---|---|---|---|
| Players | 100 | 155 | 73 | 52 | 36 | 12 | 3 | |
| 0. Today | -1.12 | -0.53 | +0.32 | +1.00 | +1.47 | +1.86 | +2.03 | 0.92 |
| 1. Refit on the April data | -1.20 | -0.51 | +0.33 | +0.98 | +1.41 | +1.72 | +1.82 | 0.93 |
| 2. Refit on today's values | -0.63 | -0.23 | +0.22 | +0.51 | +0.63 | +0.61 | +0.45 | 0.46 |
| 3. Per game, converted to per 75 | -1.51 | -0.63 | +0.05 | +0.63 | +0.92 | +1.02 | +0.75 | 1.03 |
| 4. Exact curve | -1.58 | -0.63 | +0.04 | +0.59 | +0.90 | +1.15 | +1.19 | 1.07 |
| 5. Per 75 possessions | -0.52 | -0.17 | +0.17 | +0.38 | +0.49 | +0.53 | +0.51 | 0.36 |
| 6. Options counted by possessions | -0.69 | -0.26 | +0.20 | +0.52 | +0.73 | +0.88 | +0.92 | 0.51 |
| 7. All players | -0.68 | -0.25 | +0.20 | +0.51 | +0.71 | +0.86 | +0.90 | 0.50 |
| 8. From the equal share | -0.82 | -0.40 | +0.05 | +0.37 | +0.57 | +0.71 | +0.76 | 0.50 |
| 9. Fraction due to him | -0.78 | -0.37 | +0.05 | +0.34 | +0.51 | +0.63 | +0.65 | 0.46 |
| 10. Actual passing points | -0.90 | -0.43 | +0.05 | +0.38 | +0.56 | +0.67 | +0.67 | 0.52 |
| 11. Luck removed | -0.51 | -0.25 | +0.04 | +0.26 | +0.41 | +0.53 | +0.59 | 0.33 |
| 12. Centred | -0.44 | -0.19 | +0.10 | +0.33 | +0.48 | +0.60 | +0.65 | 0.33 |

## Players

| Step | Trae Young (33.7) | Shai Gilgeous-Alexander (30.2) | Jalen Brunson (27.4) | Nikola Jokić (24.7) | Stephen Curry (20.4) | Draymond Green (15.2) | Jarrett Allen (5.6) | Derrick Jones Jr. (2.4) |
|---|---|---|---|---|---|---|---|---|
| 0. Today | +2.08 | +1.99 | +1.87 | +1.70 | +1.34 | +0.75 | -0.81 | -1.46 |
| 1. Refit on the April data | +1.83 | +1.81 | +1.73 | +1.61 | +1.29 | +0.75 | -0.78 | -1.45 |
| 2. Refit on today's values | +0.35 | +0.53 | +0.61 | +0.65 | +0.61 | +0.42 | -0.39 | -0.78 |
| 3. Per game, converted to per 75 | +0.54 | +0.89 | +0.97 | +0.90 | +0.93 | +0.63 | -0.33 | -0.93 |
| 4. Exact curve | +1.16 | +1.20 | +1.14 | +1.04 | +0.90 | +0.58 | -0.32 | -0.95 |
| 5. Per 75 possessions | +0.48 | +0.53 | +0.54 | +0.53 | +0.47 | +0.31 | -0.30 | -0.66 |
| 6. Options counted by possessions | +0.93 | +0.92 | +0.88 | +0.82 | +0.67 | +0.41 | -0.42 | -0.86 |
| 7. All players | +0.91 | +0.90 | +0.86 | +0.80 | +0.66 | +0.40 | -0.41 | -0.84 |
| 8. From the equal share | +0.76 | +0.75 | +0.72 | +0.66 | +0.51 | +0.26 | -0.56 | -0.99 |
| 9. Fraction due to him | +0.65 | +0.65 | +0.63 | +0.59 | +0.47 | +0.24 | -0.53 | -0.94 |
| 10. Actual passing points | +0.66 | +0.68 | +0.67 | +0.63 | +0.51 | +0.27 | -0.60 | -1.08 |
| 11. Luck removed | +0.60 | +0.58 | +0.54 | +0.48 | +0.37 | +0.18 | -0.35 | -0.60 |
| 12. Centred | +0.67 | +0.64 | +0.60 | +0.55 | +0.43 | +0.24 | -0.29 | -0.54 |

Numbers in brackets are on-ball plays per 75. Players with no on-ball scoring row have no Floor raising PC today, so step 0 is blank for them and steps 1–7 centre on the players who have one.

## On-ball PC plus the volume part

The volume part only makes sense together with the baseline for the player's own on-ball plays. In April, when the Floor raising coefficients were fit, on-ball plays were judged against a baseline above the on-ball average, and Floor raising gave most of that back. Since then the on-ball baseline has come down to the on-ball average, but the coefficients haven't been refit.

| Player | April: on-ball PC + Floor raising | Today: on-ball PC + Floor raising | Proposed: on-ball PC + volume part |
|---|---|---|---|
| Trae Young | -0.68 +2.08 = +1.40 | +0.71 +2.08 = +2.79 | +0.71 +0.67 = +1.37 |
| Shai Gilgeous-Alexander | +3.01 +1.99 = +5.00 | +3.20 +1.99 = +5.19 | +3.20 +0.64 = +3.84 |
| Jalen Brunson | +1.95 +1.87 = +3.83 | +2.57 +1.87 = +4.44 | +2.57 +0.60 = +3.17 |
| Nikola Jokić | +2.42 +1.70 = +4.13 | +3.91 +1.70 = +5.61 | +3.91 +0.55 = +4.45 |
| Stephen Curry | -1.03 +1.34 = +0.31 | +0.08 +1.34 = +1.42 | +0.08 +0.43 = +0.51 |
| Draymond Green | -2.13 +0.75 = -1.38 | -0.51 +0.75 = +0.24 | -0.51 +0.24 = -0.26 |
| Jarrett Allen | -0.37 -0.81 = -1.18 | +0.24 -0.81 = -0.56 | +0.24 -0.29 = -0.05 |
| Derrick Jones Jr. | -0.75 -1.46 = -2.21 | -0.48 -1.46 = -1.94 | -0.48 -0.54 = -1.02 |

