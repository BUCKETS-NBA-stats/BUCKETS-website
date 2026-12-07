# Shot quality between passer and shooter

**Generated:** 2026-12-07 05:56 UTC  
**Script:** `scripts/analysis/shot_quality_split.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 12

Season 2025-26. 200,051 shots; 41,860 assisted makes of a kind that can follow a pass (catch-and-shoot threes and twos, shots inside 10 feet; shots after a dribble move and putbacks left out). Each make stands for 1/xFG attempts (xFG floored at 0.4), so averages are over attempts, misses included. A shot's quality is its expected points minus the league average for its kind.

League average expected points per attempt, by kind: Catch-and-shoot three 1.215, Catch-and-shoot two 0.907, Inside 10 feet 1.479.

## Test 1: do shooters get different quality from passes, beyond noise?

Quality above the league per estimated attempt, for each shooter, in two halves of the season. Shooters with at least 40 assisted makes in each half. Correlation weighted by attempts. The spread beyond noise is the square root of the covariance between halves.

| Split | Shooters | Correlation between halves | Spread, observed (points per attempt) | Spread beyond noise |
|---|---|---|---|---|
| Alternate games | 197 | 0.51 | 0.036 | 0.025 |
| First and second half | 176 | 0.41 | 0.035 | 0.023 |

## Test 2: how much belongs to the shooter

Each assisted make's quality is split into a passer part and a shooter part (weighted ridge on all assisted makes, each player once as passer and once as shooter). The variance beyond noise of each part across shots comes from fits on two halves (covariance of the halves' parts).

| Split | Passer part, variance | Shooter part, variance | Shooter's share |
|---|---|---|---|
| Alternate games | 0.0001 | 0.0005 | 0.89 |
| First and second half | 0.0001 | 0.0005 | 0.90 |

**Finer kinds of shot** (inside 10 feet split into dunks, other shots under 4 feet and 4-10 feet; catch-and-shoot twos split at 16 feet), so that a shooter's mix within a kind isn't counted as quality: test 1 correlation between alternate games 0.53, spread beyond noise 0.022. Shooter's share alternate games 0.92, first and second half 0.90 (passer part, variance 0.00003, 0.00004).

Full-season split with the equivalent of 50 makes at the league average for each player. Players with at least 600 possessions.

**Size.** Change in PC per 75 if the shooter gives up his passers' parts and each passer gives up his shooters' parts. The passer change is approximate: the estimate enters padded PPPA with a weight of 600 / (plays + 600).

| | Players | SD per 75 | 5th percentile | 95th percentile | Largest |
|---|---|---|---|---|---|
| Shooters | 427 | 0.029 | -0.047 | +0.047 | 0.105 |
| Passers | 427 | 0.031 | -0.052 | +0.049 | 0.120 |

**Shooters with the best shots from passes** (100+ assisted makes)

| Player | Tm | Assisted makes | Est. attempts | Quality per attempt | His own part | Passers' part | Change, PC/75 |
|---|---|---|---|---|---|---|---|
| Jaxson Hayes | LAL | 141 | 183 | +0.090 | +0.049 | +0.014 | -0.08 |
| Ryan Kalkbrenner | CHA | 136 | 174 | +0.089 | +0.056 | +0.002 | -0.01 |
| Amen Thompson | HOU | 238 | 332 | +0.088 | +0.063 | +0.006 | -0.02 |
| Cody Williams | UTA | 115 | 178 | +0.084 | +0.052 | +0.003 | -0.01 |
| Deandre Ayton | LAL | 214 | 294 | +0.077 | +0.046 | +0.016 | -0.09 |
| Robert Williams III | POR | 111 | 155 | +0.068 | +0.040 | +0.002 | -0.01 |
| Ausar Thompson | DET | 115 | 153 | +0.066 | +0.041 | -0.002 | +0.01 |
| LeBron James | LAL | 179 | 280 | +0.066 | +0.038 | +0.014 | -0.07 |
| Nic Claxton | BKN | 131 | 176 | +0.064 | +0.042 | -0.002 | +0.01 |
| Oso Ighodaro | PHX | 128 | 167 | +0.058 | +0.036 | +0.002 | -0.01 |
| Cameron Johnson | DEN | 131 | 264 | +0.052 | +0.043 | -0.008 | +0.04 |
| Kel'el Ware | MIA | 207 | 366 | +0.048 | +0.043 | -0.007 | +0.05 |

**Shooters with the worst shots from passes**

| Player | Tm | Assisted makes | Est. attempts | Quality per attempt | His own part | Passers' part | Change, PC/75 |
|---|---|---|---|---|---|---|---|
| Jakob Poeltl | TOR | 116 | 175 | -0.137 | -0.084 | -0.005 | +0.03 |
| Nikola Jokić | DEN | 191 | 396 | -0.111 | -0.083 | -0.007 | +0.05 |
| Justin Champagnie | WAS | 117 | 220 | -0.075 | -0.046 | -0.009 | +0.05 |
| Maxime Raynaud | SAC | 150 | 243 | -0.075 | -0.049 | -0.006 | +0.03 |
| Josh Hart | NYK | 126 | 257 | -0.068 | -0.051 | +0.003 | -0.01 |
| Naji Marshall | DAL | 119 | 229 | -0.051 | -0.032 | -0.005 | +0.02 |
| Alex Sarr | WAS | 134 | 242 | -0.049 | -0.030 | -0.007 | +0.04 |
| Corey Kispert | ATL | 103 | 226 | -0.047 | -0.031 | -0.002 | +0.01 |
| Dyson Daniels | ATL | 118 | 189 | -0.045 | -0.032 | +0.003 | -0.01 |
| Zion Williamson | NOP | 113 | 157 | -0.041 | -0.021 | -0.006 | +0.02 |
| Rudy Gobert | MIN | 189 | 263 | -0.040 | -0.034 | +0.007 | -0.03 |
| Ayo Dosunmu | MIN | 161 | 337 | -0.040 | -0.035 | +0.005 | -0.04 |

**Largest shooter changes**

| Player | Tm | Assisted makes | Est. attempts | Quality per attempt | His own part | Passers' part | Change, PC/75 |
|---|---|---|---|---|---|---|---|
| Rui Hachimura | LAL | 173 | 358 | +0.015 | -0.000 | +0.015 | -0.10 |
| Deandre Ayton | LAL | 214 | 294 | +0.077 | +0.046 | +0.016 | -0.09 |
| Miles Bridges | CHA | 190 | 388 | +0.000 | -0.010 | +0.013 | -0.08 |
| Brandon Miller | CHA | 198 | 419 | +0.026 | +0.013 | +0.010 | -0.08 |
| Branden Carlson | OKC | 74 | 129 | +0.050 | +0.025 | +0.007 | -0.08 |
| Jaxson Hayes | LAL | 141 | 183 | +0.090 | +0.049 | +0.014 | -0.08 |
| Dalton Knecht | LAL | 45 | 96 | +0.012 | +0.000 | +0.011 | -0.08 |
| Doug McDermott | SAC | 46 | 113 | -0.016 | -0.012 | +0.007 | -0.07 |
| Zach LaVine | SAC | 99 | 196 | +0.011 | +0.017 | -0.015 | +0.09 |
| Domantas Sabonis | SAC | 62 | 100 | -0.063 | -0.025 | -0.013 | +0.08 |
| Tristan Vukcevic | WAS | 68 | 141 | -0.043 | -0.019 | -0.010 | +0.08 |
| Drew Eubanks | SAC | 55 | 84 | -0.126 | -0.052 | -0.013 | +0.07 |
| Julian Reese | WAS | 27 | 40 | -0.107 | -0.026 | -0.017 | +0.07 |
| Keegan Murray | SAC | 47 | 102 | -0.017 | -0.001 | -0.015 | +0.07 |
| Anthony Gill | WAS | 59 | 101 | -0.093 | -0.038 | -0.017 | +0.07 |
| Simone Fontecchio | MIA | 115 | 261 | -0.030 | -0.016 | -0.008 | +0.07 |

**Passers: largest own parts** (100+ assisted makes)

| Player | Tm | Assisted makes | Est. attempts | His own part | Shooters' part | Change, PC/75 (approx.) |
|---|---|---|---|---|---|---|
| Donte DiVincenzo | MIN | 185 | 327 | +0.035 | -0.011 | +0.04 |
| LaMelo Ball | CHA | 364 | 706 | +0.032 | -0.002 | +0.01 |
| Jalen Suggs | ORL | 206 | 363 | +0.030 | -0.006 | +0.04 |
| Austin Reaves | LAL | 188 | 331 | +0.025 | +0.016 | -0.09 |
| Marcus Smart | LAL | 118 | 195 | +0.022 | +0.020 | -0.08 |
| Isaiah Collier | UTA | 251 | 509 | +0.022 | -0.004 | +0.03 |
| Royce O'Neale | PHX | 119 | 226 | +0.021 | +0.004 | -0.01 |
| Craig Porter Jr. | CLE | 133 | 247 | +0.020 | +0.003 | -0.02 |
| Kevin Durant | HOU | 230 | 406 | +0.020 | +0.012 | -0.05 |
| Jarace Walker | IND | 133 | 240 | +0.018 | +0.004 | -0.02 |
| Cedric Coward | MEM | 100 | 195 | +0.018 | -0.004 | +0.02 |
| Derrick White | BOS | 278 | 535 | +0.017 | -0.002 | +0.01 |

**Largest passer changes**

| Player | Tm | Assisted makes | Est. attempts | His own part | Shooters' part | Change, PC/75 (approx.) |
|---|---|---|---|---|---|---|
| Alperen Sengun | HOU | 284 | 544 | +0.001 | +0.019 | -0.10 |
| Jalen Williams | OKC | 123 | 244 | +0.013 | +0.013 | -0.10 |
| Kennedy Chandler | UTA | 42 | 73 | -0.005 | +0.008 | -0.10 |
| Luka Dončić | LAL | 393 | 697 | +0.013 | +0.017 | -0.09 |
| Austin Reaves | LAL | 188 | 331 | +0.025 | +0.016 | -0.09 |
| Marcus Smart | LAL | 118 | 195 | +0.022 | +0.020 | -0.08 |
| Bronny James | LAL | 29 | 54 | +0.003 | +0.010 | -0.08 |
| Nick Smith Jr. | LAL | 23 | 42 | +0.017 | +0.014 | -0.07 |
| Trae Young | WAS | 84 | 164 | +0.008 | -0.008 | +0.12 |
| Cameron Johnson | DEN | 79 | 160 | -0.001 | -0.028 | +0.10 |
| Giannis Antetokounmpo | MIL | 146 | 336 | +0.005 | -0.011 | +0.09 |
| Keaton Wallace | ATL | 53 | 118 | -0.003 | -0.008 | +0.09 |
| Devin Carter | SAC | 62 | 117 | +0.001 | -0.010 | +0.08 |
| Christian Braun | DEN | 71 | 148 | -0.001 | -0.021 | +0.08 |
| Jamal Murray | DEN | 341 | 704 | -0.015 | -0.015 | +0.08 |
| Jalen Johnson | ATL | 391 | 773 | +0.008 | -0.013 | +0.07 |

## Test 3: sorting shots against NBA.com tracking totals

Every shot, makes and misses: inside 10 feet by distance; farther jump shots are pull-ups if the description shows a dribble move, otherwise catch-and-shoot. Compared with NBA.com's tracking totals for each player. Correlation and median gap for players with 100+ tracking attempts of that kind.

| Kind | Our attempts | NBA.com attempts | Players | Correlation | Median gap per player |
|---|---|---|---|---|---|
| Catch and shoot | 66,065 | 69,113 | 279 | 0.99 | 4% |
| Pull-up | 47,761 | 51,558 | 166 | 1.00 | 8% |
| Inside 10 feet | 85,618 | 96,040 | 313 | 0.99 | 11% |

