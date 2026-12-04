# Playmaking leaders and laggards

**Generated:** 2026-12-04 19:09 UTC  
**Script:** `scripts/analysis/playmaking_leaders.py`  
**Plan step:** 7a of `docs/2026-12-03_baseline_refinement_plan.md`  
**Data:** regular season, qualified players (Poss ≥ 600). Per 75 of the player's possessions.

## How Playmaking PC is calculated

- **Playmaking plays** = potential assists + 20% of free-throw assists + bad-pass turnovers.
- **Playmaking points** = assist points created × the share of assisted points that came on shots with one dribble or fewer + 1.7 × free-throw assists.
- **PPPA** = playmaking points ÷ playmaking plays (turnovers excluded). **Padded PPPA** adds 400 plays at the league average, which pulls low-volume passers toward average. From 2025-26 on it adds 600 plays at the passer's own shot-quality estimate instead (from NBA.com's xFG on the shots he assisted).
- Playmaking plays are split into half court and transition with a regression on his total playmaking plays, on-ball scoring plays, transition scoring plays and half-court share of scoring.
- **Half-court PC** = padded points ÷ all playmaking plays (turnovers count as plays worth nothing) × half-court playmaking plays + turnover penalty × bad-pass turnovers − half-court playmaking plays × the value of a league half-court play (including its turnover penalty). **Transition PC** works the same way against the transition baseline, with PPPA scaled up by transition's efficiency over half court.
- So a passer gains by making many potential assists whose shots go in at a high rate. A missed shot costs him the value of an average play; a bad-pass turnover costs that plus the turnover penalty.

**Columns:** PC = Playmaking PC/75 (HC = half court, TR = transition). Plays = playmaking plays/75. Pot. AST, AST, Bad-pass TOV = per 75. PPPA and padded PPPA in points per play. % PM = share of his plays that are playmaking. Total rank = rank by Total PC/75 among qualified players.

## 2024-25

395 qualified players with a Playmaking PC (36 more have none because they have no on-ball play-type rows). League average PPPA 1.251; half-court baseline 0.950 per play; transition PPPA multiplier 1.156; share of assisted points on one dribble or fewer 0.814.

### Top 25

| Rank | Player | Team | PC | HC | TR | Plays | Pot. AST | AST | Bad-pass TOV | PPPA | Padded PPPA | % PM | Total rank |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | +4.61 | +3.51 | +1.10 | 18.2 | 16.1 | 10.0 | 1.9 | 1.426 | 1.382 | 44% | 1 |
| 2 | Tyrese Haliburton | IND | +4.00 | +3.25 | +0.75 | 18.3 | 17.0 | 9.9 | 1.1 | 1.302 | 1.289 | 52% | 3 |
| 3 | Chris Paul | SAS | +3.53 | +2.98 | +0.55 | 18.1 | 16.4 | 9.6 | 1.6 | 1.338 | 1.314 | 65% | 10 |
| 4 | T.J. McConnell | IND | +3.10 | +2.59 | +0.51 | 17.7 | 15.9 | 8.9 | 1.6 | 1.321 | 1.294 | 50% | 14 |
| 5 | Tyus Jones | PHX | +3.06 | +2.52 | +0.54 | 13.2 | 11.9 | 7.3 | 1.1 | 1.406 | 1.350 | 52% | 12 |
| 6 | Tre Jones | CHI | +3.02 | +2.46 | +0.56 | 14.9 | 14.1 | 7.6 | 0.7 | 1.247 | 1.249 | 72% | 31 |
| 7 | Giannis Antetokounmpo | MIL | +2.83 | +2.05 | +0.77 | 13.0 | 11.8 | 6.9 | 1.1 | 1.345 | 1.312 | 32% | 4 |
| 8 | Darius Garland | CLE | +2.75 | +2.17 | +0.57 | 15.0 | 13.0 | 7.9 | 1.7 | 1.387 | 1.344 | 41% | 5 |
| 9 | Cameron Payne | NYK | +2.52 | +1.94 | +0.58 | 10.4 | 9.4 | 6.9 | 0.9 | 1.482 | 1.346 | 39% | 40 |
| 10 | Mike Conley | MIN | +2.39 | +2.05 | +0.34 | 11.4 | 10.2 | 6.8 | 1.1 | 1.432 | 1.350 | 51% | 43 |
| 11 | Collin Gillespie | PHX | +2.29 | +2.16 | +0.13 | 11.1 | 10.3 | 6.3 | 0.7 | 1.319 | 1.268 | 47% | 24 |
| 12 | Ben Simmons | LAC | +2.28 | +1.69 | +0.59 | 18.7 | 16.4 | 9.6 | 2.2 | 1.305 | 1.281 | 73% | 73 |
| 13 | Cade Cunningham | DET | +2.21 | +1.70 | +0.51 | 18.6 | 15.8 | 9.4 | 2.5 | 1.329 | 1.308 | 42% | 19 |
| 14 | Tyrese Maxey | PHI | +2.20 | +1.70 | +0.50 | 11.6 | 10.4 | 6.0 | 1.1 | 1.341 | 1.304 | 33% | 13 |
| 15 | Andrew Nembhard | IND | +2.03 | +1.61 | +0.42 | 12.2 | 11.0 | 6.3 | 1.1 | 1.295 | 1.277 | 49% | 94 |
| 16 | Spencer Dinwiddie | DAL | +1.88 | +1.51 | +0.38 | 10.6 | 9.4 | 5.9 | 1.2 | 1.382 | 1.327 | 44% | 50 |
| 17 | Dejounte Murray | NOP | +1.84 | +1.38 | +0.46 | 15.5 | 13.2 | 8.0 | 2.1 | 1.363 | 1.305 | 43% | 112 |
| 18 | Domantas Sabonis | SAC | +1.82 | +1.38 | +0.44 | 11.4 | 10.0 | 6.4 | 1.3 | 1.325 | 1.297 | 40% | 48 |
| 19 | Jaylin Williams | OKC | +1.79 | +1.44 | +0.35 | 8.8 | 7.9 | 5.5 | 0.9 | 1.486 | 1.322 | 45% | 113 |
| 20 | James Harden | LAC | +1.77 | +1.37 | +0.40 | 17.1 | 14.3 | 9.1 | 2.7 | 1.355 | 1.327 | 44% | 15 |
| 21 | LaMelo Ball | CHA | +1.74 | +1.38 | +0.36 | 16.8 | 14.6 | 8.3 | 2.1 | 1.276 | 1.266 | 37% | 45 |
| 22 | Miles McBride | NYK | +1.74 | +1.38 | +0.36 | 7.5 | 6.9 | 4.4 | 0.5 | 1.395 | 1.312 | 35% | 106 |
| 23 | Jimmy Butler III | GSW | +1.73 | +1.43 | +0.29 | 14.0 | 12.9 | 6.4 | 0.9 | 1.165 | 1.199 | 56% | 26 |
| 24 | Khris Middleton | WAS | +1.68 | +1.47 | +0.21 | 13.0 | 11.6 | 6.3 | 1.3 | 1.257 | 1.253 | 50% | 23 |
| 25 | Jeff Dowtin Jr. | PHI | +1.65 | +1.60 | +0.05 | 10.2 | 9.5 | 4.7 | 0.5 | 1.164 | 1.226 | 42% | 36 |

### Bottom 25

| Rank | Player | Team | PC | HC | TR | Plays | Pot. AST | AST | Bad-pass TOV | PPPA | Padded PPPA | % PM | Total rank |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 371 | Nick Richards | PHX | -0.17 | -0.16 | -0.01 | 3.3 | 2.6 | 1.5 | 0.7 | 1.173 | 1.237 | 26% | 290 |
| 372 | Craig Porter Jr. | CLE | -0.21 | +0.17 | -0.38 | 12.2 | 10.5 | 5.0 | 1.7 | 1.026 | 1.190 | 52% | 130 |
| 373 | Josh Okogie | CHA | -0.22 | -0.11 | -0.12 | 6.2 | 5.0 | 2.0 | 1.1 | 1.075 | 1.220 | 41% | 242 |
| 374 | Jabari Smith Jr. | HOU | -0.24 | -0.14 | -0.10 | 3.0 | 2.4 | 1.3 | 0.6 | 1.187 | 1.237 | 18% | 346 |
| 375 | Moussa Diabaté | CHA | -0.25 | -0.09 | -0.16 | 4.9 | 4.1 | 1.7 | 0.8 | 1.013 | 1.191 | 31% | 362 |
| 376 | Victor Wembanyama | SAS | -0.26 | -0.25 | -0.01 | 9.0 | 7.3 | 4.0 | 1.7 | 1.178 | 1.219 | 27% | 158 |
| 377 | Keon Johnson | BKN | -0.30 | -0.10 | -0.19 | 8.3 | 7.1 | 3.4 | 1.1 | 1.055 | 1.157 | 32% | 368 |
| 378 | Landry Shamet | NYK | -0.31 | -0.12 | -0.19 | 3.0 | 2.4 | 1.3 | 0.6 | 0.980 | 1.222 | 21% | 283 |
| 379 | Steven Adams | HOU | -0.33 | -0.26 | -0.07 | 6.5 | 5.0 | 3.1 | 1.4 | 1.267 | 1.255 | 37% | 386 |
| 380 | Andre Jackson Jr. | MIL | -0.33 | -0.13 | -0.20 | 7.6 | 6.3 | 3.1 | 1.3 | 1.137 | 1.217 | 49% | 364 |
| 381 | Karlo Matković | NOP | -0.34 | -0.31 | -0.03 | 4.3 | 3.3 | 2.1 | 1.0 | 1.286 | 1.256 | 26% | 300 |
| 382 | Adem Bona | PHI | -0.34 | -0.33 | -0.01 | 2.8 | 2.1 | 1.1 | 0.7 | 1.033 | 1.226 | 20% | 313 |
| 383 | Jordan Poole | WAS | -0.36 | -0.25 | -0.11 | 12.9 | 11.0 | 5.3 | 1.8 | 1.099 | 1.158 | 37% | 86 |
| 384 | Tyrese Martin | BKN | -0.36 | -0.14 | -0.21 | 8.0 | 6.7 | 3.5 | 1.3 | 1.099 | 1.195 | 35% | 312 |
| 385 | Josh Green | CHA | -0.37 | -0.14 | -0.23 | 5.7 | 4.8 | 2.1 | 0.8 | 1.030 | 1.166 | 38% | 351 |
| 386 | Vasilije Micic | PHX | -0.38 | -0.03 | -0.35 | 15.4 | 13.1 | 6.2 | 2.2 | 1.064 | 1.175 | 50% | 366 |
| 387 | Jett Howard | ORL | -0.38 | -0.20 | -0.18 | 6.3 | 5.1 | 2.3 | 1.2 | 1.092 | 1.220 | 31% | 385 |
| 388 | Ziaire Williams | BKN | -0.38 | -0.21 | -0.17 | 4.8 | 3.9 | 2.1 | 0.9 | 1.090 | 1.205 | 25% | 348 |
| 389 | Antonio Reeves | NOP | -0.39 | -0.29 | -0.10 | 4.7 | 3.6 | 2.1 | 1.1 | 1.302 | 1.258 | 25% | 263 |
| 390 | Justin Champagnie | WAS | -0.40 | -0.21 | -0.19 | 4.1 | 3.2 | 1.6 | 0.8 | 1.129 | 1.223 | 25% | 272 |
| 391 | Jamal Cain | NOP | -0.49 | -0.28 | -0.21 | 4.1 | 3.2 | 1.6 | 0.9 | 1.158 | 1.242 | 26% | 336 |
| 392 | Vince Williams Jr. | MEM | -0.50 | -0.18 | -0.32 | 8.3 | 6.8 | 3.9 | 1.6 | 1.080 | 1.218 | 41% | 361 |
| 393 | Jalen Suggs | ORL | -0.64 | -0.34 | -0.30 | 12.9 | 10.7 | 4.8 | 2.0 | 1.073 | 1.176 | 38% | 281 |
| 394 | Brice Sensabaugh | UTA | -0.78 | -0.58 | -0.20 | 6.9 | 5.3 | 2.7 | 1.5 | 1.143 | 1.213 | 29% | 181 |
| 395 | Deni Avdija | POR | -1.11 | -0.77 | -0.34 | 12.0 | 10.1 | 4.8 | 1.8 | 1.017 | 1.110 | 39% | 163 |

## 2025-26

391 qualified players with a Playmaking PC (36 more have none because they have no on-ball play-type rows). League average PPPA 1.256; half-court baseline 0.951 per play; transition PPPA multiplier 1.161; share of assisted points on one dribble or fewer 0.804.

### Top 25

| Rank | Player | Team | PC | HC | TR | Plays | Pot. AST | AST | Bad-pass TOV | PPPA | Padded PPPA | % PM | Total rank |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | DEN | +4.34 | +3.27 | +1.07 | 20.6 | 18.0 | 11.0 | 2.4 | 1.399 | 1.361 | 49% | 1 |
| 2 | T.J. McConnell | IND | +3.90 | +3.22 | +0.68 | 20.6 | 19.1 | 10.7 | 1.3 | 1.294 | 1.259 | 56% | 7 |
| 3 | Ty Jerome | MEM | +3.36 | +2.74 | +0.63 | 14.4 | 13.4 | 9.3 | 0.9 | 1.497 | 1.273 | 36% | 3 |
| 4 | LaMelo Ball | CHA | +3.02 | +2.46 | +0.56 | 18.0 | 15.8 | 9.5 | 2.0 | 1.357 | 1.327 | 42% | 12 |
| 5 | Ryan Nembhard | DAL | +2.85 | +2.23 | +0.62 | 16.2 | 14.5 | 9.7 | 1.6 | 1.379 | 1.302 | 56% | 79 |
| 6 | Andrew Nembhard | IND | +2.78 | +2.29 | +0.49 | 16.6 | 15.1 | 8.8 | 1.3 | 1.280 | 1.264 | 49% | 28 |
| 7 | Cade Cunningham | DET | +2.59 | +2.02 | +0.57 | 21.5 | 18.8 | 10.6 | 2.4 | 1.266 | 1.273 | 48% | 16 |
| 8 | Jalen Williams | OKC | +2.53 | +1.92 | +0.61 | 12.3 | 11.3 | 6.9 | 0.9 | 1.339 | 1.290 | 40% | 25 |
| 9 | Davion Mitchell | MIA | +2.52 | +2.05 | +0.46 | 15.5 | 14.0 | 8.0 | 1.3 | 1.312 | 1.276 | 62% | 33 |
| 10 | Cam Spencer | MEM | +2.35 | +2.00 | +0.35 | 16.0 | 14.4 | 8.4 | 1.4 | 1.274 | 1.266 | 56% | 9 |
| 11 | Isaiah Collier | UTA | +2.34 | +1.81 | +0.53 | 20.8 | 18.6 | 9.8 | 2.0 | 1.217 | 1.236 | 58% | 38 |
| 12 | Stephon Castle | SAS | +2.27 | +1.67 | +0.60 | 17.3 | 15.2 | 8.8 | 2.0 | 1.306 | 1.284 | 49% | 41 |
| 13 | Dejounte Murray | NOP | +2.26 | +1.84 | +0.42 | 16.9 | 14.8 | 8.3 | 1.9 | 1.297 | 1.280 | 46% | 47 |
| 14 | Dyson Daniels | ATL | +2.22 | +1.66 | +0.56 | 11.7 | 10.5 | 6.4 | 1.1 | 1.363 | 1.315 | 49% | 98 |
| 15 | Tyus Jones | DEN | +2.17 | +1.81 | +0.36 | 11.0 | 10.2 | 6.0 | 0.7 | 1.354 | 1.262 | 66% | 136 |
| 16 | Trae Young | WAS | +2.11 | +1.58 | +0.53 | 22.5 | 19.5 | 10.6 | 2.7 | 1.247 | 1.257 | 62% | 18 |
| 17 | Jamal Shead | TOR | +2.11 | +1.87 | +0.24 | 18.3 | 16.3 | 8.9 | 1.7 | 1.233 | 1.247 | 63% | 75 |
| 18 | LeBron James | LAL | +2.10 | +1.49 | +0.60 | 15.2 | 13.2 | 8.1 | 1.9 | 1.314 | 1.310 | 43% | 21 |
| 19 | De'Aaron Fox | SAS | +2.07 | +1.58 | +0.49 | 14.9 | 13.2 | 7.2 | 1.5 | 1.289 | 1.270 | 46% | 24 |
| 20 | Kyle Anderson | MIN | +2.01 | +1.61 | +0.40 | 9.2 | 8.4 | 5.4 | 0.7 | 1.345 | 1.309 | 62% | 107 |
| 21 | Payton Pritchard | BOS | +1.81 | +1.60 | +0.21 | 11.9 | 11.1 | 6.2 | 0.7 | 1.216 | 1.230 | 40% | 26 |
| 22 | Immanuel Quickley | TOR | +1.78 | +1.35 | +0.43 | 12.8 | 11.7 | 6.8 | 1.0 | 1.243 | 1.240 | 44% | 32 |
| 23 | Mike Conley | MIN | +1.76 | +1.45 | +0.31 | 10.5 | 9.6 | 5.8 | 0.8 | 1.366 | 1.262 | 55% | 144 |
| 24 | Nic Claxton | BKN | +1.69 | +1.32 | +0.37 | 9.6 | 8.9 | 4.9 | 0.6 | 1.244 | 1.248 | 42% | 120 |
| 25 | Jalen Johnson | ATL | +1.68 | +1.21 | +0.46 | 16.3 | 14.2 | 8.0 | 1.9 | 1.254 | 1.257 | 44% | 35 |

### Bottom 25

| Rank | Player | Team | PC | HC | TR | Plays | Pot. AST | AST | Bad-pass TOV | PPPA | Padded PPPA | % PM | Total rank |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 367 | Dalton Knecht | LAL | -0.19 | -0.06 | -0.14 | 3.4 | 2.7 | 1.2 | 0.6 | 1.124 | 1.239 | 21% | 365 |
| 368 | Matas Buzelis | CHI | -0.20 | -0.16 | -0.03 | 5.5 | 4.5 | 2.5 | 1.0 | 1.170 | 1.214 | 23% | 246 |
| 369 | De'Andre Hunter | SAC | -0.20 | -0.14 | -0.06 | 6.6 | 5.4 | 2.7 | 1.2 | 1.172 | 1.231 | 29% | 283 |
| 370 | Russell Westbrook | SAC | -0.21 | -0.21 | +0.00 | 17.3 | 14.3 | 8.2 | 2.8 | 1.201 | 1.223 | 72% | 190 |
| 371 | Josh Green | CHA | -0.21 | -0.19 | -0.02 | 4.0 | 3.2 | 2.0 | 0.8 | 1.333 | 1.264 | 33% | 315 |
| 372 | Brice Sensabaugh | UTA | -0.23 | -0.17 | -0.05 | 6.9 | 5.5 | 2.8 | 1.3 | 1.208 | 1.245 | 27% | 143 |
| 373 | Hugo González | BOS | -0.23 | -0.04 | -0.19 | 3.8 | 3.2 | 1.5 | 0.6 | 1.023 | 1.209 | 28% | 368 |
| 374 | Ziaire Williams | BKN | -0.24 | -0.07 | -0.17 | 4.5 | 3.6 | 1.7 | 0.8 | 1.096 | 1.253 | 25% | 319 |
| 375 | Drew Eubanks | SAC | -0.29 | -0.14 | -0.15 | 3.1 | 2.5 | 1.2 | 0.6 | 1.013 | 1.242 | 21% | 380 |
| 376 | Bennedict Mathurin | LAC | -0.29 | -0.23 | -0.06 | 6.3 | 5.1 | 2.8 | 1.2 | 1.187 | 1.226 | 32% | 270 |
| 377 | Taurean Prince | MIL | -0.30 | -0.24 | -0.06 | 6.4 | 5.0 | 3.0 | 1.4 | 1.340 | 1.252 | 35% | 158 |
| 378 | Daniel Gafford | DAL | -0.31 | -0.30 | -0.01 | 3.6 | 2.7 | 1.7 | 0.9 | 1.335 | 1.249 | 24% | 239 |
| 379 | Zach LaVine | SAC | -0.33 | -0.09 | -0.24 | 6.6 | 5.6 | 2.6 | 0.9 | 0.980 | 1.182 | 28% | 103 |
| 380 | Bub Carrington | WAS | -0.34 | -0.15 | -0.19 | 13.2 | 10.8 | 6.0 | 2.2 | 1.190 | 1.221 | 52% | 153 |
| 381 | Rob Dillingham | CHI | -0.41 | -0.31 | -0.10 | 12.9 | 10.3 | 5.3 | 2.5 | 1.198 | 1.248 | 57% | 357 |
| 382 | Yanic Konan Niederhäuser | LAC | -0.43 | -0.40 | -0.03 | 2.3 | 1.6 | 1.1 | 0.7 | 1.295 | 1.255 | 17% | 305 |
| 383 | Toumani Camara | POR | -0.43 | -0.35 | -0.08 | 6.4 | 5.2 | 2.7 | 1.2 | 1.183 | 1.211 | 34% | 314 |
| 384 | Cam Whitmore | WAS | -0.47 | -0.13 | -0.34 | 3.6 | 3.0 | 1.5 | 0.6 | 1.018 | 1.249 | 18% | 366 |
| 385 | Shaedon Sharpe | POR | -0.52 | -0.38 | -0.14 | 8.3 | 6.7 | 3.1 | 1.5 | 1.138 | 1.206 | 26% | 200 |
| 386 | Jaden Hardy | WAS | -0.59 | -0.53 | -0.07 | 4.8 | 3.5 | 2.2 | 1.3 | 1.244 | 1.264 | 29% | 318 |
| 387 | Javonte Green | DET | -0.62 | -0.33 | -0.30 | 3.9 | 3.0 | 1.4 | 0.9 | 1.041 | 1.234 | 26% | 276 |
| 388 | Taelon Peter | IND | -0.66 | -0.45 | -0.21 | 7.0 | 5.4 | 3.1 | 1.5 | 1.204 | 1.259 | 37% | 348 |
| 389 | Terrence Shannon Jr. | MIN | -0.77 | -0.08 | -0.69 | 7.1 | 6.0 | 2.5 | 1.1 | 0.884 | 1.215 | 35% | 225 |
| 390 | Matisse Thybulle | POR | -0.82 | -0.57 | -0.25 | 5.1 | 3.7 | 2.1 | 1.3 | 1.259 | 1.267 | 35% | 316 |
| 391 | Nick Richards | CHI | -0.89 | -0.87 | -0.02 | 2.7 | 1.6 | 0.8 | 1.1 | 1.005 | 1.254 | 38% | 388 |

