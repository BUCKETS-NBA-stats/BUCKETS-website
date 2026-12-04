# Off-ball groups — implied combined baselines

**Generated:** 2026-12-04 07:29 UTC  
**Script:** `scripts/analysis/volume_credit_groups.py`

Each play type keeps its own baseline (`docs/volume_credit_examples.md`). Each group adds up its members and reports the baseline that the total implies:

    PC_G = N_G · (p_G − b_G)
    N_G  = Σ n_k            p_G = Σ n_k·p_k / N_G
    b_G  = Σ n_k·b_k / N_G  = avg_G − Σ c_k·(n_k − E_k) / N_G

- **avg_G** = Σ n_k·avg_k / N_G: the league average for the plays he ran (his play types, weighted by how many of each).
- **c_k** = s_k·(avg_k − HC): the play type's credit per extra play; **E_k** his expected plays of that type for his position.
- So the group baseline is his play-type average minus his total volume credit spread over his group plays. It is defined even when a member has zero plays.

Groups as in `build_season.py`: space = spot-up + off-screen, partner = roll/pop + handoff, crash = cut + putbacks; all off-ball = space + partner + crash. Transition is separate, not part of off-ball. Population tables: qualified (Poss ≥ 600), all seasons. A missing play-type row counts as zero plays, except when expected plays are 20 or more and his unrecorded possessions could hold them (then unknown, no deduction).

## 1. Implied group baseline across players

Median b_G and median (b_G − avg_G) by group volume relative to his expected group volume (sum of the members' expected plays).

| Group | under ½: b / b − avg_G | ½–¾: b / b − avg_G | ¾–1¼: b / b − avg_G | 1¼–2: b / b − avg_G | over 2: b / b − avg_G | 99th pct b | Max b |
|---|---|---|---|---|---|---|---|
| Space (spot-up + off-screen) | 1.20 / +0.15 (n=440) | 1.09 / +0.04 (n=725) | 1.05 / -0.00 (n=2463) | 1.02 / -0.02 (n=990) | 1.00 / -0.04 (n=193) | 1.43 | 2.12 |
| Partner (roll/pop + handoff) | 1.08 / +0.07 (n=563) | 1.06 / +0.03 (n=978) | 1.03 / +0.00 (n=1833) | 1.02 / -0.02 (n=1017) | 1.00 / -0.02 (n=223) | 1.31 | 1.63 |
| Crash (cut + putbacks) | 1.64 / +0.38 (n=495) | 1.38 / +0.14 (n=710) | 1.24 / +0.00 (n=1674) | 1.17 / -0.08 (n=1053) | 1.11 / -0.14 (n=338) | 2.12 | 4.00 |
| All off-ball (space + partner + crash) | 1.17 / +0.12 (n=90) | 1.12 / +0.04 (n=694) | 1.09 / +0.00 (n=3613) | 1.05 / -0.02 (n=668) | 1.05 / -0.04 (n=14) | 1.26 | 1.74 |
| Transition (separate from off-ball) | 1.32 / +0.20 (n=391) | 1.20 / +0.08 (n=1044) | 1.13 / +0.01 (n=2459) | 1.08 / -0.04 (n=874) | 1.04 / -0.08 (n=112) | 1.48 | 2.16 |

**Share of qualified player-seasons below half their expected group volume** (zero plays included), against the share of member play-type rows below half their own expected volume:

| Group | Group under ½ | Member rows under ½ | Group with < 10 plays |
|---|---|---|---|
| Space (spot-up + off-screen) | 14% | 32% | 5% |
| Partner (roll/pop + handoff) | 20% | 48% | 9% |
| Crash (cut + putbacks) | 25% | 29% | 16% |
| All off-ball (space + partner + crash) | 2% | 36% | 0% |
| Transition (separate from off-ball) | 10% | 10% | 4% |

## 2. Examples, 2024-25

### Space (spot-up + off-screen)

| Player | N | E | p | avg_G | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| Stephen Curry | 447 | 234 | 1.342 | 1.058 | 1.058 → **1.042** | +127.2 → **+134.4** |
| Klay Thompson | 407 | 305 | 1.099 | 1.070 | 1.070 → **1.059** | +12.0 → **+16.4** |
| Karl-Anthony Towns | 324 | 126 | 1.273 | 1.079 | 1.079 → **1.033** | +63.1 → **+77.9** |
| Brook Lopez | 259 | 129 | 1.122 | 1.087 | 1.087 → **1.042** | +9.1 → **+20.7** |
| Nikola Jokić | 279 | 133 | 1.330 | 1.068 | 1.068 → **1.039** | +73.1 → **+81.1** |
| Jarrett Allen | 17 | 117 | 0.800 | 1.087 | 1.087 → **1.568** | -4.9 → **-13.1** |
| Steven Adams | 0 | 40 | — | — | — | +0.0 → **-3.3** |
| Giannis Antetokounmpo | 95 | 260 | 0.783 | 1.087 | 1.087 → **1.226** | -28.8 → **-42.1** |
| Amen Thompson | 107 | 342 | 0.870 | 1.087 | 1.087 → **1.253** | -23.2 → **-41.0** |
| Josh Hart | 297 | 421 | 1.056 | 1.087 | 1.087 → **1.110** | -9.3 → **-16.2** |

- **Karl-Anthony Towns**: N = 324. avg_G = (270×1.087 + 54×1.036) / 324 = 1.079. Volume credit = 0.086×(270 − 117) + 0.038×(54 − 10) = +14.8. b = 1.079 − (+14.8) / 324 = 1.033. PC = 324 × (1.273 − 1.033) = +77.9 (+1.08/g).
- **Jarrett Allen**: N = 17. avg_G = (17×1.087 + 0×1.036) / 17 = 1.087. Volume credit = 0.086×(17 − 109) + 0.038×(0 − 9) = -8.2. b = 1.087 − (-8.2) / 17 = 1.568. PC = 17 × (0.800 − 1.568) = -13.1 (-0.16/g).

### Partner (roll/pop + handoff)

| Player | N | E | p | avg_G | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| Stephen Curry | 138 | 73 | 1.289 | 1.017 | 1.017 → **1.006** | +37.5 → **+39.0** |
| Klay Thompson | 158 | 71 | 1.165 | 1.027 | 1.027 → **1.013** | +21.8 → **+24.0** |
| Karl-Anthony Towns | 226 | 228 | 1.271 | 1.119 | 1.119 → **1.129** | +34.2 → **+32.0** |
| Brook Lopez | 220 | 233 | 1.236 | 1.139 | 1.139 → **1.143** | +21.3 → **+20.4** |
| Nikola Jokić | 222 | 240 | 1.358 | 1.129 | 1.129 → **1.140** | +50.8 → **+48.3** |
| Jarrett Allen | 241 | 212 | 1.373 | 1.139 | 1.139 → **1.128** | +56.2 → **+58.9** |
| Steven Adams | 38 | 72 | 0.768 | 1.139 | 1.139 → **1.213** | -14.1 → **-16.9** |
| Giannis Antetokounmpo | 171 | 130 | 1.187 | 1.125 | 1.125 → **1.106** | +10.6 → **+13.9** |
| Amen Thompson | 58 | 80 | 0.998 | 1.069 | 1.069 → **1.070** | -4.1 → **-4.2** |
| Josh Hart | 56 | 106 | 1.214 | 1.098 | 1.098 → **1.069** | +6.5 → **+8.1** |

- **Klay Thompson**: N = 158. avg_G = (27×1.139 + 131×1.004) / 158 = 1.027. Volume credit = 0.085×(27 − 14) + 0.015×(131 − 57) = +2.2. b = 1.027 − (+2.2) / 158 = 1.013. PC = 158 × (1.165 − 1.013) = +24.0 (+0.33/g).
- **Josh Hart**: N = 56. avg_G = (39×1.139 + 17×1.004) / 56 = 1.098. Volume credit = 0.085×(39 − 6) + 0.015×(17 − 100) = +1.6. b = 1.098 − (+1.6) / 56 = 1.069. PC = 56 × (1.214 − 1.069) = +8.1 (+0.11/g).

### Crash (cut + putbacks)

| Player | N | E | p | avg_G | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| Stephen Curry | 99 | 31 | 1.433 | 1.299 | 1.266 → **1.124** | +16.5 → **+30.6** |
| Klay Thompson | 55 | 66 | 1.187 | 1.282 | 1.234 → **1.315** | -2.6 → **-7.1** |
| Karl-Anthony Towns | 255 | 339 | 1.380 | 1.213 | 1.108 → **1.306** | +69.2 → **+18.7** |
| Brook Lopez | 179 | 348 | 1.557 | 1.272 | 1.216 → **1.459** | +60.9 → **+17.5** |
| Nikola Jokić | 325 | 358 | 1.385 | 1.251 | 1.178 → **1.271** | +67.2 → **+36.9** |
| Jarrett Allen | 372 | 316 | 1.360 | 1.274 | 1.220 → **1.226** | +52.1 → **+49.9** |
| Steven Adams | 137 | 107 | 1.123 | 1.200 | 1.083 → **1.183** | +5.4 → **-8.2** |
| Giannis Antetokounmpo | 262 | 188 | 1.496 | 1.256 | 1.188 → **1.192** | +80.7 → **+79.5** |
| Amen Thompson | 245 | 83 | 1.354 | 1.273 | 1.218 → **1.118** | +33.3 → **+57.8** |
| Josh Hart | 183 | 80 | 1.280 | 1.269 | 1.211 → **1.141** | +12.7 → **+25.6** |

- **Stephen Curry**: N = 99. avg_G = (79×1.339 + 20×1.142) / 99 = 1.299. Volume credit = 0.272×(79 − 20) + 0.147×(20 − 11) = +17.4. b = 1.299 − (+17.4) / 99 = 1.124. PC = 99 × (1.433 − 1.124) = +30.6 (+0.44/g).
- **Brook Lopez**: N = 179. avg_G = (118×1.339 + 61×1.142) / 179 = 1.272. Volume credit = 0.272×(118 − 187) + 0.147×(61 − 160) = -33.5. b = 1.272 − (-33.5) / 179 = 1.459. PC = 179 × (1.557 − 1.459) = +17.5 (+0.22/g).

### All off-ball (space + partner + crash)

| Player | N | E | p | avg_G | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| Stephen Curry | 684 | 338 | 1.345 | 1.085 | 1.080 → **1.046** | +181.2 → **+204.0** |
| Klay Thompson | 620 | 443 | 1.124 | 1.078 | 1.073 → **1.070** | +31.2 → **+33.3** |
| Karl-Anthony Towns | 805 | 693 | 1.306 | 1.133 | 1.099 → **1.147** | +166.5 → **+128.6** |
| Brook Lopez | 658 | 710 | 1.278 | 1.155 | 1.140 → **1.189** | +91.3 → **+58.5** |
| Nikola Jokić | 826 | 732 | 1.359 | 1.157 | 1.128 → **1.158** | +191.0 → **+166.3** |
| Jarrett Allen | 630 | 646 | 1.350 | 1.217 | 1.185 → **1.198** | +103.4 → **+95.7** |
| Steven Adams | 175 | 218 | 1.046 | 1.186 | 1.096 → **1.208** | -8.7 → **-28.4** |
| Giannis Antetokounmpo | 528 | 578 | 1.267 | 1.183 | 1.149 → **1.170** | +62.4 → **+51.3** |
| Amen Thompson | 410 | 505 | 1.177 | 1.196 | 1.163 → **1.147** | +5.9 → **+12.6** |
| Josh Hart | 536 | 607 | 1.149 | 1.150 | 1.131 → **1.116** | +9.9 → **+17.5** |

- **Stephen Curry**: N = 684. avg_G = (192×1.087 + 255×1.036 + 124×1.004 + 14×1.139 + 79×1.339 + 20×1.142) / 684 = 1.085. Volume credit = 0.086×(192 − 210) + 0.038×(255 − 24) + 0.015×(124 − 67) + 0.085×(14 − 6) + 0.272×(79 − 20) + 0.147×(20 − 11) = +26.1. b = 1.085 − (+26.1) / 684 = 1.046. PC = 684 × (1.345 − 1.046) = +204.0 (+2.91/g).
- **Steven Adams**: N = 175. avg_G = (0×1.087 + 0×1.036 + 0×1.004 + 38×1.139 + 40×1.339 + 97×1.142) / 175 = 1.186. Volume credit = 0.086×(0 − 37) + 0.038×(0 − 3) + 0.015×(0 − 1) + 0.085×(38 − 71) + 0.272×(40 − 58) + 0.147×(97 − 49) = -3.8. b = 1.186 − (-3.8) / 175 = 1.208. PC = 175 × (1.046 − 1.208) = -28.4 (-0.49/g).

### Transition (separate from off-ball)

| Player | N | E | p | avg_G | Baseline today → new | PC today → new |
|---|---|---|---|---|---|---|
| Stephen Curry | 342 | 399 | 1.157 | 1.131 | 1.054 → **1.151** | +35.0 → **+1.9** |
| Klay Thompson | 232 | 250 | 1.120 | 1.131 | 1.074 → **1.140** | +10.6 → **-4.7** |
| Karl-Anthony Towns | 276 | 143 | 1.246 | 1.131 | 1.080 → **1.072** | +45.7 → **+48.1** |
| Brook Lopez | 90 | 147 | 1.311 | 1.131 | 1.131 → **1.207** | +16.2 → **+9.4** |
| Nikola Jokić | 356 | 151 | 1.421 | 1.131 | 1.062 → **1.060** | +127.8 → **+128.2** |
| Jarrett Allen | 139 | 133 | 1.523 | 1.131 | 1.131 → **1.126** | +54.4 → **+55.1** |
| Steven Adams | 17 | 45 | 1.280 | 1.131 | 1.131 → **1.331** | +2.5 → **-0.9** |
| Giannis Antetokounmpo | 536 | 219 | 1.351 | 1.131 | 1.027 → **1.059** | +174.0 → **+156.8** |
| Amen Thompson | 333 | 274 | 1.213 | 1.131 | 1.053 → **1.109** | +53.2 → **+34.6** |
| Josh Hart | 396 | 377 | 1.272 | 1.131 | 1.059 → **1.125** | +84.2 → **+58.1** |

