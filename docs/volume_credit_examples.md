# Worked examples — new baseline formula (2024-25)

**Generated:** 2026-12-04 07:28 UTC  
**Script:** `scripts/analysis/volume_credit_examples.py` (expected plays from `volume_credit_options.py`)

For each play type, PC is volume times efficiency above a baseline that depends on volume:

    PC = n · (p − b)
    b  = avg − s·(avg − HC) · (n − E) / n

- **n**: the player's plays of this type (transition: scoring + playmaking plays, as the pipeline counts them).
- **p**: his points per play, after the turnover adjustment the pipeline already makes.
- **b**: the baseline points per play for a player with his volume.
- **avg**: the play type's league points per play this season.
- **HC**: a league half-court possession, 0.978 points this season.
- **s**: the player's share of the play type's extra value (step 5: one share per play type, the same at every volume).
- **E**: expected plays: how many plays of this type an average player at his position would get in his possessions.

**How the baseline moves.** s·(avg − HC) is the *credit per extra play*: what one more play of this type is worth over a half-court possession, times the player's share of it. (n − E)/n is the share of his plays that are above (or, if negative, below) what's expected for his position. The baseline is the play-type average minus the credit per extra play times that share:

| Volume | (n − E)/n | Baseline b |
|---|---|---|
| Half of expected | −1 | avg + credit per extra play |
| At expected | 0 | avg |
| Twice expected | ½ | avg − ½ × credit per extra play |
| Four times expected | ¾ | avg − ¾ × credit per extra play |
| Far above expected | → 1 | → avg − credit per extra play = (1 − s)·avg + s·HC |

So a high-volume player is judged against a lower bar, since part of his extra plays are his own doing, and a low-volume player against a higher one. With zero plays the baseline is undefined but n·b is not: PC = −s·(avg − HC)·E.

Players with 2500+ possessions, chosen to span volume and efficiency. "Today" is the current pipeline: off-ball play types use the play-type average as the baseline, putbacks use half court, and transition uses a blend at a league-average volume threshold.

## Spot-Up

avg = 1.087, HC = 0.978, s = 0.79 → credit per extra play = 0.79 × (1.087 − 0.978) = **0.086**. Baseline: 1.001 far above expected, 1.044 at twice expected, 1.087 at expected, 1.173 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Karl-Anthony Towns | 270 | 117 | 1.306 | 1.087 → **1.038** | +59.1 → **+72.3** |
| High volume, inefficient | Alex Sarr | 247 | 95 | 0.976 | 1.087 → **1.034** | -27.3 → **-14.3** |
| At expected, efficient | Ty Jerome | 161 | 173 | 1.412 | 1.087 → **1.094** | +52.3 → **+51.2** |
| At expected, average | Jake LaRavia | 122 | 133 | 1.086 | 1.087 → **1.095** | -0.2 → **-1.1** |
| Well below expected | Amen Thompson | 107 | 293 | 0.870 | 1.087 → **1.236** | -23.2 → **-39.2** |

- **Karl-Anthony Towns** (high volume, efficient): (270 − 117) / 270 = +0.568; b = 1.087 − 0.086 × +0.568 = 1.038; PC = 270 × (1.306 − 1.038) = +72.3 (+1.00/g over 72 games).
- **Alex Sarr** (high volume, inefficient): (247 − 95) / 247 = +0.615; b = 1.087 − 0.086 × +0.615 = 1.034; PC = 247 × (0.976 − 1.034) = -14.3 (-0.21/g over 67 games).
- **Ty Jerome** (at expected, efficient): (161 − 173) / 161 = -0.077; b = 1.087 − 0.086 × -0.077 = 1.094; PC = 161 × (1.412 − 1.094) = +51.2 (+0.73/g over 70 games).
- **Jake LaRavia** (at expected, average): (122 − 133) / 122 = -0.094; b = 1.087 − 0.086 × -0.094 = 1.095; PC = 122 × (1.086 − 1.095) = -1.1 (-0.02/g over 66 games).
- **Amen Thompson** (well below expected): (107 − 293) / 107 = -1.738; b = 1.087 − 0.086 × -1.738 = 1.236; PC = 107 × (0.870 − 1.236) = -39.2 (-0.57/g over 69 games).

## Off-Screen

avg = 1.036, HC = 0.978, s = 0.65 → credit per extra play = 0.65 × (1.036 − 0.978) = **0.038**. Baseline: 0.998 far above expected, 1.017 at twice expected, 1.036 at expected, 1.073 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Payton Pritchard | 52 | 24 | 1.588 | 1.036 → **1.015** | +28.7 → **+29.8** |
| High volume, inefficient | Jerami Grant | 63 | 29 | 0.680 | 1.036 → **1.015** | -22.4 → **-21.1** |
| At expected, efficient | Tyrese Haliburton | 39 | 41 | 1.490 | 1.036 → **1.038** | +17.7 → **+17.6** |
| At expected, average | RJ Barrett | 38 | 43 | 1.067 | 1.036 → **1.040** | +1.2 → **+1.0** |
| Well below expected | Dyson Daniels | 14 | 71 | 0.742 | 1.036 → **1.191** | -4.1 → **-6.3** |

- **Payton Pritchard** (high volume, efficient): (52 − 24) / 52 = +0.546; b = 1.036 − 0.038 × +0.546 = 1.015; PC = 52 × (1.588 − 1.015) = +29.8 (+0.37/g over 80 games).
- **Jerami Grant** (high volume, inefficient): (63 − 29) / 63 = +0.539; b = 1.036 − 0.038 × +0.539 = 1.015; PC = 63 × (0.680 − 1.015) = -21.1 (-0.45/g over 47 games).
- **Tyrese Haliburton** (at expected, efficient): (39 − 41) / 39 = -0.059; b = 1.036 − 0.038 × -0.059 = 1.038; PC = 39 × (1.490 − 1.038) = +17.6 (+0.24/g over 73 games).
- **RJ Barrett** (at expected, average): (38 − 43) / 38 = -0.120; b = 1.036 − 0.038 × -0.120 = 1.040; PC = 38 × (1.067 − 1.040) = +1.0 (+0.02/g over 58 games).
- **Dyson Daniels** (well below expected): (14 − 71) / 14 = -4.105; b = 1.036 − 0.038 × -4.105 = 1.191; PC = 14 × (0.742 − 1.191) = -6.3 (-0.08/g over 76 games).

## Handoff

avg = 1.004, HC = 0.978, s = 0.57 → credit per extra play = 0.57 × (1.004 − 0.978) = **0.015**. Baseline: 0.989 far above expected, 0.996 at twice expected, 1.004 at expected, 1.018 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Simone Fontecchio | 40 | 18 | 1.206 | 1.004 → **0.996** | +8.1 → **+8.4** |
| High volume, inefficient | RJ Barrett | 115 | 48 | 0.866 | 1.004 → **0.995** | -15.8 → **-14.8** |
| At expected, efficient | Tyrese Haliburton | 93 | 83 | 1.266 | 1.004 → **1.002** | +24.4 → **+24.6** |
| At expected, average | Jaylen Brown | 66 | 65 | 1.005 | 1.004 → **1.003** | +0.1 → **+0.1** |
| Well below expected | Josh Hart | 17 | 100 | 1.322 | 1.004 → **1.074** | +5.4 → **+4.2** |

- **Simone Fontecchio** (high volume, efficient): (40 − 18) / 40 = +0.550; b = 1.004 − 0.015 × +0.550 = 0.996; PC = 40 × (1.206 − 0.996) = +8.4 (+0.11/g over 75 games).
- **RJ Barrett** (high volume, inefficient): (115 − 48) / 115 = +0.581; b = 1.004 − 0.015 × +0.581 = 0.995; PC = 115 × (0.866 − 0.995) = -14.8 (-0.26/g over 58 games).
- **Tyrese Haliburton** (at expected, efficient): (93 − 83) / 93 = +0.105; b = 1.004 − 0.015 × +0.105 = 1.002; PC = 93 × (1.266 − 1.002) = +24.6 (+0.34/g over 73 games).
- **Jaylen Brown** (at expected, average): (66 − 65) / 66 = +0.016; b = 1.004 − 0.015 × +0.016 = 1.003; PC = 66 × (1.005 − 1.003) = +0.1 (+0.00/g over 63 games).
- **Josh Hart** (well below expected): (17 − 100) / 17 = -4.868; b = 1.004 − 0.015 × -4.868 = 1.074; PC = 17 × (1.322 − 1.074) = +4.2 (+0.05/g over 77 games).

## Roll and Pop

avg = 1.139, HC = 0.978, s = 0.53 → credit per extra play = 0.53 × (1.139 − 0.978) = **0.085**. Baseline: 1.054 far above expected, 1.097 at twice expected, 1.139 at expected, 1.224 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Isaiah Joe | 61 | 2 | 1.318 | 1.139 → **1.057** | +10.9 → **+15.9** |
| High volume, inefficient | Dyson Daniels | 57 | 9 | 0.996 | 1.139 → **1.068** | -8.2 → **-4.1** |
| At expected, efficient | Onyeka Okongwu | 192 | 194 | 1.340 | 1.139 → **1.140** | +38.6 → **+38.4** |
| At expected, average | Jaden McDaniels | 33 | 34 | 1.139 | 1.139 → **1.141** | +0.0 → **-0.1** |
| Well below expected | Keegan Murray | 16 | 82 | 0.715 | 1.139 → **1.490** | -6.8 → **-12.4** |

- **Isaiah Joe** (high volume, efficient): (61 − 2) / 61 = +0.966; b = 1.139 − 0.085 × +0.966 = 1.057; PC = 61 × (1.318 − 1.057) = +15.9 (+0.21/g over 74 games).
- **Dyson Daniels** (high volume, inefficient): (57 − 9) / 57 = +0.835; b = 1.139 − 0.085 × +0.835 = 1.068; PC = 57 × (0.996 − 1.068) = -4.1 (-0.05/g over 76 games).
- **Onyeka Okongwu** (at expected, efficient): (192 − 194) / 192 = -0.010; b = 1.139 − 0.085 × -0.010 = 1.140; PC = 192 × (1.340 − 1.140) = +38.4 (+0.52/g over 74 games).
- **Jaden McDaniels** (at expected, average): (33 − 34) / 33 = -0.022; b = 1.139 − 0.085 × -0.022 = 1.141; PC = 33 × (1.139 − 1.141) = -0.1 (-0.00/g over 82 games).
- **Keegan Murray** (well below expected): (16 − 82) / 16 = -4.127; b = 1.139 − 0.085 × -4.127 = 1.490; PC = 16 × (0.715 − 1.490) = -12.4 (-0.16/g over 76 games).

## Open Rim (cut)

avg = 1.339, HC = 0.978, s = 0.75 → credit per extra play = 0.75 × (1.339 − 0.978) = **0.272**. Baseline: 1.067 far above expected, 1.203 at twice expected, 1.339 at expected, 1.611 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Stephen Curry | 79 | 20 | 1.552 | 1.339 → **1.135** | +16.8 → **+32.9** |
| High volume, inefficient | Scotty Pippen Jr. | 45 | 19 | 0.993 | 1.339 → **1.182** | -15.6 → **-8.5** |
| At expected, efficient | Payton Pritchard | 17 | 19 | 1.833 | 1.339 → **1.373** | +8.4 → **+7.8** |
| At expected, average | Onyeka Okongwu | 172 | 158 | 1.351 | 1.339 → **1.317** | +2.1 → **+5.9** |
| Well below expected | Jaren Jackson Jr. | 47 | 122 | 1.724 | 1.339 → **1.773** | +18.1 → **-2.3** |

- **Stephen Curry** (high volume, efficient): (79 − 20) / 79 = +0.750; b = 1.339 − 0.272 × +0.750 = 1.135; PC = 79 × (1.552 − 1.135) = +32.9 (+0.47/g over 70 games).
- **Scotty Pippen Jr.** (high volume, inefficient): (45 − 19) / 45 = +0.577; b = 1.339 − 0.272 × +0.577 = 1.182; PC = 45 × (0.993 − 1.182) = -8.5 (-0.11/g over 79 games).
- **Payton Pritchard** (at expected, efficient): (17 − 19) / 17 = -0.125; b = 1.339 − 0.272 × -0.125 = 1.373; PC = 17 × (1.833 − 1.373) = +7.8 (+0.10/g over 80 games).
- **Onyeka Okongwu** (at expected, average): (172 − 158) / 172 = +0.082; b = 1.339 − 0.272 × +0.082 = 1.317; PC = 172 × (1.351 − 1.317) = +5.9 (+0.08/g over 74 games).
- **Jaren Jackson Jr.** (well below expected): (47 − 122) / 47 = -1.595; b = 1.339 − 0.272 × -1.595 = 1.773; PC = 47 × (1.724 − 1.773) = -2.3 (-0.03/g over 74 games).

## Putbacks

avg = 1.142, HC = 0.978, s = 0.90 → credit per extra play = 0.90 × (1.142 − 0.978) = **0.147**. Baseline: 0.995 far above expected, 1.068 at twice expected, 1.142 at expected, 1.289 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | John Collins | 68 | 25 | 1.470 | 0.978 → **1.050** | +33.5 → **+28.6** |
| High volume, inefficient | Stephon Castle | 50 | 19 | 0.991 | 0.978 → **1.050** | +0.6 → **-3.0** |
| At expected, efficient | Tyler Herro | 21 | 22 | 1.456 | 0.978 → **1.149** | +10.0 → **+6.4** |
| At expected, average | Tristan da Silva | 25 | 26 | 1.148 | 0.978 → **1.148** | +4.2 → **-0.0** |
| Well below expected | Brook Lopez | 61 | 160 | 1.552 | 0.978 → **1.381** | +35.0 → **+10.4** |

- **John Collins** (high volume, efficient): (68 − 25) / 68 = +0.626; b = 1.142 − 0.147 × +0.626 = 1.050; PC = 68 × (1.470 − 1.050) = +28.6 (+0.71/g over 40 games).
- **Stephon Castle** (high volume, inefficient): (50 − 19) / 50 = +0.627; b = 1.142 − 0.147 × +0.627 = 1.050; PC = 50 × (0.991 − 1.050) = -3.0 (-0.04/g over 81 games).
- **Tyler Herro** (at expected, efficient): (21 − 22) / 21 = -0.050; b = 1.142 − 0.147 × -0.050 = 1.149; PC = 21 × (1.456 − 1.149) = +6.4 (+0.08/g over 77 games).
- **Tristan da Silva** (at expected, average): (25 − 26) / 25 = -0.043; b = 1.142 − 0.147 × -0.043 = 1.148; PC = 25 × (1.148 − 1.148) = -0.0 (-0.00/g over 74 games).
- **Brook Lopez** (well below expected): (61 − 160) / 61 = -1.629; b = 1.142 − 0.147 × -1.629 = 1.381; PC = 61 × (1.552 − 1.381) = +10.4 (+0.13/g over 80 games).

## Transition

avg = 1.131, HC = 0.978, s = 0.80 → credit per extra play = 0.80 × (1.131 − 0.978) = **0.122**. Baseline: 1.009 far above expected, 1.070 at twice expected, 1.131 at expected, 1.253 at half of expected, and higher still below that.

| Case | Player | n | E | p | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| High volume, efficient | Nikola Jokić | 356 | 151 | 1.421 | 1.062 → **1.060** | +127.8 → **+128.2** |
| High volume, inefficient | Alex Sarr | 199 | 112 | 0.994 | 1.085 → **1.078** | -18.1 → **-16.7** |
| At expected, efficient | Jarrett Allen | 139 | 133 | 1.523 | 1.131 → **1.126** | +54.4 → **+55.1** |
| At expected, average | Luguentz Dort | 220 | 230 | 1.131 | 1.087 → **1.136** | +9.8 → **-1.0** |
| Well below expected | Gabe Vincent | 78 | 251 | 1.217 | 1.131 → **1.401** | +6.7 → **-14.4** |

- **Nikola Jokić** (high volume, efficient): (356 − 151) / 356 = +0.576; b = 1.131 − 0.122 × +0.576 = 1.060; PC = 356 × (1.421 − 1.060) = +128.2 (+1.83/g over 70 games).
- **Alex Sarr** (high volume, inefficient): (199 − 112) / 199 = +0.436; b = 1.131 − 0.122 × +0.436 = 1.078; PC = 199 × (0.994 − 1.078) = -16.7 (-0.25/g over 67 games).
- **Jarrett Allen** (at expected, efficient): (139 − 133) / 139 = +0.040; b = 1.131 − 0.122 × +0.040 = 1.126; PC = 139 × (1.523 − 1.126) = +55.1 (+0.67/g over 82 games).
- **Luguentz Dort** (at expected, average): (220 − 230) / 220 = -0.044; b = 1.131 − 0.122 × -0.044 = 1.136; PC = 220 × (1.131 − 1.136) = -1.0 (-0.01/g over 71 games).
- **Gabe Vincent** (well below expected): (78 − 251) / 78 = -2.218; b = 1.131 − 0.122 × -2.218 = 1.401; PC = 78 × (1.217 − 1.401) = -14.4 (-0.20/g over 72 games).

