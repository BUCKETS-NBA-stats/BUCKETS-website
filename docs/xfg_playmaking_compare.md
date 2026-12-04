# Playmaking leaders and laggards: league-average vs shot-quality padding

**Generated:** 2026-12-04 19:09 UTC  
**Script:** `scripts/analysis/xfg_playmaking_compare.py`  
**Data:** regular season, players with Poss ≥ 600. Playmaking PC per 75 of the player's possessions.

Two ways of padding PPPA (playmaking points per playmaking play, turnovers excluded) before it goes into Playmaking PC. Everything else is the same full pipeline calculation.

- **League average, 400 plays:** actual PPPA averaged with 400 plays at the league average.
- **Shot quality, 600 plays:** actual PPPA averaged with 600 plays at the passer's own shot-quality estimate: points on his assisted makes ÷ the sum of 1/xFG over those makes (NBA.com xFG; settings in `docs/calculation_spec.md`, Phase 3). This estimates the quality of every shot his passes led to, misses included. This is what the pipeline uses from 2025-26 on.

In each table, the left half ranks by the league-average method and the right half by the shot-quality method. The rank columns beside each player show where the other method puts him.

## 2025-26

391 players with Poss ≥ 600. xFG from 1193 games. Change from league-average to shot-quality padding: typical 0.07 PC/75, largest 0.48; 47 players move more than 25 places.

### Top 25

| | League average, 400 plays | PC/75 | Rank with shot quality | | Shot quality, 600 plays | PC/75 | Rank with league average |
|---|---|---|---|---|---|---|---|
| 1 | Nikola Jokić | +4.36 | 1 | 1 | Nikola Jokić | +4.34 | 1 |
| 2 | T.J. McConnell | +4.19 | 2 | 2 | T.J. McConnell | +3.90 | 2 |
| 3 | Ty Jerome | +3.84 | 3 | 3 | Ty Jerome | +3.36 | 3 |
| 4 | Ryan Nembhard | +3.07 | 5 | 4 | LaMelo Ball | +3.02 | 5 |
| 5 | LaMelo Ball | +2.99 | 4 | 5 | Ryan Nembhard | +2.85 | 4 |
| 6 | Andrew Nembhard | +2.88 | 6 | 6 | Andrew Nembhard | +2.78 | 6 |
| 7 | Davion Mitchell | +2.71 | 9 | 7 | Cade Cunningham | +2.59 | 10 |
| 8 | Jalen Williams | +2.54 | 8 | 8 | Jalen Williams | +2.53 | 8 |
| 9 | Tyus Jones | +2.46 | 15 | 9 | Davion Mitchell | +2.52 | 7 |
| 10 | Cade Cunningham | +2.44 | 7 | 10 | Cam Spencer | +2.35 | 11 |
| 11 | Cam Spencer | +2.36 | 10 | 11 | Isaiah Collier | +2.34 | 14 |
| 12 | Stephon Castle | +2.34 | 12 | 12 | Stephon Castle | +2.27 | 12 |
| 13 | Dyson Daniels | +2.31 | 14 | 13 | Dejounte Murray | +2.26 | 16 |
| 14 | Isaiah Collier | +2.25 | 11 | 14 | Dyson Daniels | +2.22 | 13 |
| 15 | De'Aaron Fox | +2.16 | 19 | 15 | Tyus Jones | +2.17 | 9 |
| 16 | Dejounte Murray | +2.10 | 13 | 16 | Trae Young | +2.11 | 18 |
| 17 | Mike Conley | +2.06 | 23 | 17 | Jamal Shead | +2.11 | 19 |
| 18 | Trae Young | +2.03 | 16 | 18 | LeBron James | +2.10 | 20 |
| 19 | Jamal Shead | +2.02 | 17 | 19 | De'Aaron Fox | +2.07 | 15 |
| 20 | LeBron James | +1.92 | 18 | 20 | Kyle Anderson | +2.01 | 22 |
| 21 | Immanuel Quickley | +1.85 | 22 | 21 | Payton Pritchard | +1.81 | 23 |
| 22 | Kyle Anderson | +1.83 | 20 | 22 | Immanuel Quickley | +1.78 | 21 |
| 23 | Payton Pritchard | +1.81 | 21 | 23 | Mike Conley | +1.76 | 17 |
| 24 | Giannis Antetokounmpo | +1.80 | 30 | 24 | Nic Claxton | +1.69 | 30 |
| 25 | Josh Hart | +1.80 | 28 | 25 | Jalen Johnson | +1.68 | 33 |

### Bottom 25

| | League average, 400 plays | PC/75 | Rank with shot quality | | Shot quality, 600 plays | PC/75 | Rank with league average |
|---|---|---|---|---|---|---|---|
| 391 | Nick Richards | -0.92 | 391 | 391 | Nick Richards | -0.89 | 391 |
| 390 | Terrence Shannon Jr. | -0.85 | 389 | 390 | Matisse Thybulle | -0.82 | 389 |
| 389 | Matisse Thybulle | -0.84 | 390 | 389 | Terrence Shannon Jr. | -0.77 | 390 |
| 388 | Taelon Peter | -0.71 | 388 | 388 | Taelon Peter | -0.66 | 388 |
| 387 | Javonte Green | -0.68 | 387 | 387 | Javonte Green | -0.62 | 387 |
| 386 | Jaden Hardy | -0.63 | 386 | 386 | Jaden Hardy | -0.59 | 386 |
| 385 | Rob Dillingham | -0.55 | 381 | 385 | Shaedon Sharpe | -0.52 | 384 |
| 384 | Shaedon Sharpe | -0.51 | 385 | 384 | Cam Whitmore | -0.47 | 383 |
| 383 | Cam Whitmore | -0.49 | 384 | 383 | Toumani Camara | -0.43 | 380 |
| 382 | Yanic Konan Niederhäuser | -0.42 | 382 | 382 | Yanic Konan Niederhäuser | -0.43 | 382 |
| 381 | Bub Carrington | -0.41 | 380 | 381 | Rob Dillingham | -0.41 | 385 |
| 380 | Toumani Camara | -0.40 | 383 | 380 | Bub Carrington | -0.34 | 381 |
| 379 | Zach LaVine | -0.40 | 379 | 379 | Zach LaVine | -0.33 | 379 |
| 378 | Ziaire Williams | -0.33 | 374 | 378 | Daniel Gafford | -0.31 | 373 |
| 377 | Drew Eubanks | -0.30 | 375 | 377 | Taurean Prince | -0.30 | 369 |
| 376 | Bennedict Mathurin | -0.27 | 376 | 376 | Bennedict Mathurin | -0.29 | 376 |
| 375 | Brice Sensabaugh | -0.27 | 372 | 375 | Drew Eubanks | -0.29 | 377 |
| 374 | Gradey Dick | -0.26 | 366 | 374 | Ziaire Williams | -0.24 | 378 |
| 373 | Daniel Gafford | -0.26 | 378 | 373 | Hugo González | -0.23 | 368 |
| 372 | Russell Westbrook | -0.25 | 370 | 372 | Brice Sensabaugh | -0.23 | 375 |
| 371 | Ronald Holland II | -0.24 | 365 | 371 | Josh Green | -0.21 | 365 |
| 370 | Nolan Traore | -0.23 | 354 | 370 | Russell Westbrook | -0.21 | 372 |
| 369 | Taurean Prince | -0.23 | 377 | 369 | De'Andre Hunter | -0.20 | 366 |
| 368 | Hugo González | -0.22 | 373 | 368 | Matas Buzelis | -0.20 | 362 |
| 367 | Khris Middleton | -0.21 | 360 | 367 | Dalton Knecht | -0.19 | 363 |

## 2026-27

215 players with Poss ≥ 600. xFG from 323 games. Change from league-average to shot-quality padding: typical 0.07 PC/75, largest 0.71; 7 players move more than 25 places.

### Top 25

| | League average, 400 plays | PC/75 | Rank with shot quality | | Shot quality, 600 plays | PC/75 | Rank with league average |
|---|---|---|---|---|---|---|---|
| 1 | Josh Giddey | +3.16 | 1 | 1 | Josh Giddey | +3.04 | 1 |
| 2 | Alperen Sengun | +3.07 | 2 | 2 | Alperen Sengun | +3.02 | 2 |
| 3 | Immanuel Quickley | +2.91 | 10 | 3 | Nikola Jokić | +2.74 | 5 |
| 4 | Davion Mitchell | +2.78 | 6 | 4 | Fred VanVleet | +2.54 | 6 |
| 5 | Nikola Jokić | +2.72 | 3 | 5 | Cam Spencer | +2.49 | 7 |
| 6 | Fred VanVleet | +2.64 | 4 | 6 | Davion Mitchell | +2.48 | 4 |
| 7 | Cam Spencer | +2.58 | 5 | 7 | Cade Cunningham | +2.37 | 10 |
| 8 | LeBron James | +2.36 | 8 | 8 | LeBron James | +2.24 | 8 |
| 9 | Cooper Flagg | +2.28 | 9 | 9 | Cooper Flagg | +2.22 | 9 |
| 10 | Cade Cunningham | +2.24 | 7 | 10 | Immanuel Quickley | +2.20 | 3 |
| 11 | Dyson Daniels | +2.13 | 11 | 11 | Dyson Daniels | +2.14 | 11 |
| 12 | Bones Hyland | +2.13 | 17 | 12 | Stephon Castle | +1.98 | 14 |
| 13 | Payton Pritchard | +2.10 | 14 | 13 | Jordan Goodwin | +1.97 | 19 |
| 14 | Stephon Castle | +1.97 | 12 | 14 | Payton Pritchard | +1.96 | 13 |
| 15 | Ausar Thompson | +1.95 | 15 | 15 | Ausar Thompson | +1.90 | 15 |
| 16 | Giannis Antetokounmpo | +1.93 | 19 | 16 | Tre Jones | +1.88 | 24 |
| 17 | VJ Edgecombe | +1.88 | 22 | 17 | Bones Hyland | +1.86 | 12 |
| 18 | Domantas Sabonis | +1.83 | 21 | 18 | Jamal Shead | +1.86 | 20 |
| 19 | Jordan Goodwin | +1.82 | 13 | 19 | Giannis Antetokounmpo | +1.83 | 16 |
| 20 | Jamal Shead | +1.78 | 18 | 20 | Andrew Nembhard | +1.79 | 21 |
| 21 | Andrew Nembhard | +1.75 | 20 | 21 | Domantas Sabonis | +1.74 | 18 |
| 22 | Dylan Harper | +1.66 | 25 | 22 | VJ Edgecombe | +1.73 | 17 |
| 23 | Coby White | +1.66 | 23 | 23 | Coby White | +1.64 | 23 |
| 24 | Tre Jones | +1.65 | 16 | 24 | Jalen Brunson | +1.64 | 27 |
| 25 | Day'Ron Sharpe | +1.63 | 29 | 25 | Dylan Harper | +1.63 | 22 |

### Bottom 25

| | League average, 400 plays | PC/75 | Rank with shot quality | | Shot quality, 600 plays | PC/75 | Rank with league average |
|---|---|---|---|---|---|---|---|
| 215 | Hugo González | -1.24 | 215 | 215 | Hugo González | -1.22 | 215 |
| 214 | Baylor Scheierman | -1.16 | 214 | 214 | Baylor Scheierman | -1.05 | 214 |
| 213 | Josh Okogie | -0.95 | 213 | 213 | Josh Okogie | -0.96 | 213 |
| 212 | Derik Queen | -0.87 | 210 | 212 | Matisse Thybulle | -0.79 | 210 |
| 211 | Collin Murray-Boyles | -0.85 | 211 | 211 | Collin Murray-Boyles | -0.77 | 211 |
| 210 | Matisse Thybulle | -0.80 | 212 | 210 | Derik Queen | -0.74 | 212 |
| 209 | Marcus Smart | -0.69 | 208 | 209 | Paul George | -0.74 | 208 |
| 208 | Paul George | -0.60 | 209 | 208 | Marcus Smart | -0.64 | 209 |
| 207 | Zach LaVine | -0.59 | 207 | 207 | Zach LaVine | -0.57 | 207 |
| 206 | Caleb Wilson | -0.52 | 204 | 206 | Toumani Camara | -0.46 | 205 |
| 205 | Toumani Camara | -0.45 | 206 | 205 | Cameron Johnson | -0.45 | 202 |
| 204 | Egor Dëmin | -0.45 | 203 | 204 | Caleb Wilson | -0.45 | 206 |
| 203 | Brandon Miller | -0.43 | 199 | 203 | Egor Dëmin | -0.40 | 204 |
| 202 | Cameron Johnson | -0.43 | 205 | 202 | Max Christie | -0.38 | 201 |
| 201 | Max Christie | -0.40 | 202 | 201 | P.J. Washington | -0.36 | 200 |
| 200 | P.J. Washington | -0.40 | 201 | 200 | Charles Bassey | -0.32 | 198 |
| 199 | Ace Bailey | -0.36 | 196 | 199 | Brandon Miller | -0.31 | 203 |
| 198 | Charles Bassey | -0.32 | 200 | 198 | Jerami Grant | -0.31 | 197 |
| 197 | Jerami Grant | -0.27 | 198 | 197 | Aaron Wiggins | -0.30 | 191 |
| 196 | Jalen Suggs | -0.24 | 195 | 196 | Ace Bailey | -0.29 | 199 |
| 195 | Tre Johnson | -0.24 | 189 | 195 | Jalen Suggs | -0.24 | 196 |
| 194 | Khaman Maluach | -0.23 | 194 | 194 | Khaman Maluach | -0.23 | 194 |
| 193 | Naz Reid | -0.23 | 185 | 193 | John Collins | -0.20 | 188 |
| 192 | Neemias Queta | -0.22 | 190 | 192 | Trevon Brazile | -0.19 | 186 |
| 191 | Aaron Wiggins | -0.22 | 197 | 191 | Jalen Green | -0.18 | 189 |

