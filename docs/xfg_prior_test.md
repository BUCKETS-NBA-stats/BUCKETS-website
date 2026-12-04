# Shot quality as the padding target for PPPA

**Generated:** 2026-12-04 18:17 UTC  
**Script:** `scripts/analysis/xfg_prior_test.py` (data from `scripts/analysis/xfg_fetch.py`)  
**Seasons:** 2025-26 (full xFG data) and 2026-27 to date, regular season

## What is tested

Padded PPPA pulls a passer's actual PPPA toward the league average, as if he had 400 extra plays at league average. The alternative pulls it toward his own **shot-quality estimate**: the expected points per attempt of the shots his passes created, worked out from NBA.com's xFG on the shots he assisted.

- Each assisted make with xFG q stands in for 1/q attempts of that quality (a make at 0.25 stands for four attempts, three of them missed). So **expected points per attempt = points on his assisted makes ÷ the sum of 1/xFG over those makes**. This estimates the quality of all his passes' shots, misses included, and most of his teammates' shooting luck cancels out.
- Settings: xFG floored at 0.40 (a rare make at very low xFG would otherwise count as many attempts); shots described with a dribble move (pull-up, step back, driving, fadeaway, turnaround, floater) left out, to match the one-dribble rule for potential assists; a passer with few assisted makes is pulled toward the league's shot quality by 50 extra makes.
- The estimate is rescaled so the league average matches league PPPA (this absorbs free-throw assists, and-ones and the one-dribble rule).

**How accuracy is measured** (the same way PADDING_VOLUME was set): predict actual PPPA in a later sample, take the RMSE across players with 50+ playmaking plays in both, and choose the **least padding whose RMSE is within 0.3% of the best**.

- **Year over year (main test):** 2025-26 predicts 2026-27 to date. 200 players.
- **Odd/even games:** one half of each player's 2025-26 games predicts the other half, both ways round. 331 players. This test also picked the settings above, so the year-over-year test is independent of that choice.

## Result

| | Year over year | Odd/even games |
|---|---|---|
| Toward league average: least padding within 0.3% of best | **500** | 1200 |
| Toward shot-quality estimate: least padding within 0.3% of best | **600** | 1500 |
| RMSE, toward league average, 400 plays (current) | 0.1551 | 0.1584 |
| RMSE, toward league average, best | 0.1542 | 0.1550 |
| RMSE, toward shot-quality estimate, 600 plays | 0.1536 | 0.1559 |
| RMSE, toward shot-quality estimate, best | 0.1532 | 0.1537 |
| RMSE, shot-quality estimate alone | 0.1546 | 0.1537 |

### RMSE by amount of padding

Excess = how far above that column's best RMSE.

| Padding plays | Year over year: toward league | Excess | Toward estimate | Excess | Odd/even: toward league | Excess | Toward estimate | Excess |
|---|---|---|---|---|---|---|---|---|
| 0 | 0.1777 | 15.3% | 0.1777 | 16.0% | 0.2063 | 33.1% | 0.2063 | 34.3% |
| 50 | 0.1673 | 8.5% | 0.1672 | 9.1% | 0.1801 | 16.2% | 0.1798 | 17.0% |
| 100 | 0.1624 | 5.3% | 0.1622 | 5.9% | 0.1706 | 10.1% | 0.1702 | 10.8% |
| 150 | 0.1596 | 3.5% | 0.1593 | 4.0% | 0.1659 | 7.0% | 0.1654 | 7.6% |
| 200 | 0.1579 | 2.4% | 0.1575 | 2.8% | 0.1631 | 5.2% | 0.1625 | 5.7% |
| 300 | 0.1560 | 1.2% | 0.1555 | 1.5% | 0.1600 | 3.2% | 0.1593 | 3.7% |
| 400 | 0.1551 | 0.6% | 0.1545 | 0.9% | 0.1584 | 2.2% | 0.1576 | 2.6% |
| 500 | 0.1546 | 0.3% | 0.1540 | 0.5% | 0.1574 | 1.5% | 0.1565 | 1.9% |
| 600 | 0.1544 | 0.1% | 0.1536 | 0.3% | 0.1568 | 1.1% | 0.1559 | 1.4% |
| 700 | 0.1542 | 0.0% | 0.1534 | 0.2% | 0.1564 | 0.9% | 0.1554 | 1.1% |
| 800 | 0.1542 | 0.0% | 0.1533 | 0.1% | 0.1560 | 0.7% | 0.1550 | 0.9% |
| 1000 | 0.1542 | 0.0% | 0.1532 | 0.0% | 0.1557 | 0.4% | 0.1546 | 0.6% |
| 1200 | 0.1542 | 0.0% | 0.1532 | 0.0% | 0.1554 | 0.3% | 0.1543 | 0.4% |
| 1500 | 0.1544 | 0.1% | 0.1532 | 0.0% | 0.1552 | 0.1% | 0.1540 | 0.3% |
| 2000 | 0.1546 | 0.3% | 0.1534 | 0.1% | 0.1551 | 0.0% | 0.1538 | 0.1% |
| 3000 | 0.1550 | 0.6% | 0.1536 | 0.3% | 0.1550 | 0.0% | 0.1537 | 0.0% |
| 4000 | 0.1553 | 0.7% | 0.1538 | 0.4% | 0.1550 | 0.0% | 0.1537 | 0.0% |
| 6000 | 0.1556 | 0.9% | 0.1540 | 0.5% | 0.1551 | 0.0% | 0.1537 | 0.0% |
| 10000 | 0.1559 | 1.1% | 0.1542 | 0.7% | 0.1551 | 0.1% | 0.1537 | 0.0% |

### Spread of padded PPPA (2025-26, Poss ≥ 600)

Standard deviation across players. Actual (unpadded) PPPA: 0.138.

| Padding plays | Toward league average | Toward shot-quality estimate |
|---|---|---|
| 400 | 0.039 | 0.041 |
| 600 | 0.030 | 0.034 |
| 1000 | 0.021 | 0.027 |
| 2000 | 0.012 | 0.022 |
| 4000 | 0.007 | 0.020 |

## What it would change (2025-26)

Padded PPPA now (400 plays toward the league average) against padded toward each passer's shot-quality estimate with 600 plays. The change in Playmaking PC/75 is approximate: change in padded PPPA × playmaking plays (turnovers excluded), per 75 possessions. Poss ≥ 600.

Typical change 0.08 PC/75; largest 0.53.

**Biggest gains**

| Player | Plays | Actual PPPA | Shot-quality estimate | Padded now | Padded toward estimate | Change, PC/75 |
|---|---|---|---|---|---|---|
| Craig Porter Jr. | 391 | 1.144 | 1.291 | 1.201 | 1.233 | +0.40 |
| Bez Mbeng | 99 | 1.173 | 1.297 | 1.240 | 1.279 | +0.33 |
| Jrue Holiday | 634 | 1.175 | 1.284 | 1.207 | 1.228 | +0.32 |
| Blake Wesley | 123 | 1.136 | 1.277 | 1.229 | 1.253 | +0.29 |
| Tyrese Proctor | 142 | 1.090 | 1.276 | 1.213 | 1.241 | +0.29 |
| Jordan Poole | 216 | 1.268 | 1.304 | 1.261 | 1.295 | +0.28 |
| Tre Jones | 701 | 1.088 | 1.262 | 1.149 | 1.168 | +0.27 |
| Kevin Durant | 700 | 1.238 | 1.313 | 1.245 | 1.273 | +0.26 |
| Kennedy Chandler | 131 | 1.205 | 1.275 | 1.244 | 1.262 | +0.26 |
| Cameron Payne | 96 | 1.219 | 1.286 | 1.250 | 1.276 | +0.24 |
| Caris LeVert | 313 | 1.131 | 1.275 | 1.202 | 1.225 | +0.24 |
| Marcus Smart | 282 | 1.357 | 1.328 | 1.299 | 1.338 | +0.23 |
| Jayson Tatum | 162 | 1.153 | 1.272 | 1.227 | 1.247 | +0.23 |
| Luka Dončić | 872 | 1.328 | 1.314 | 1.305 | 1.322 | +0.23 |
| LeBron James | 703 | 1.314 | 1.307 | 1.293 | 1.311 | +0.23 |

**Biggest drops**

| Player | Plays | Actual PPPA | Shot-quality estimate | Padded now | Padded toward estimate | Change, PC/75 |
|---|---|---|---|---|---|---|
| Ty Jerome | 123 | 1.497 | 1.229 | 1.314 | 1.275 | -0.53 |
| D'Angelo Russell | 181 | 1.401 | 1.229 | 1.302 | 1.269 | -0.43 |
| Mike Conley | 262 | 1.366 | 1.217 | 1.300 | 1.263 | -0.37 |
| Tyus Jones | 267 | 1.359 | 1.223 | 1.298 | 1.265 | -0.34 |
| T.J. McConnell | 521 | 1.294 | 1.231 | 1.278 | 1.260 | -0.34 |
| Dennis Schröder | 551 | 1.340 | 1.224 | 1.305 | 1.280 | -0.31 |
| Ryan Nembhard | 444 | 1.379 | 1.247 | 1.321 | 1.303 | -0.27 |
| Davion Mitchell | 798 | 1.319 | 1.229 | 1.298 | 1.280 | -0.25 |
| Giannis Antetokounmpo | 388 | 1.173 | 1.215 | 1.216 | 1.199 | -0.24 |
| Jamal Murray | 967 | 1.277 | 1.216 | 1.271 | 1.253 | -0.23 |
| Ayo Dosunmu | 431 | 1.319 | 1.220 | 1.289 | 1.261 | -0.23 |
| Bones Hyland | 301 | 1.355 | 1.238 | 1.299 | 1.277 | -0.20 |
| Josh Hart | 526 | 1.362 | 1.240 | 1.317 | 1.297 | -0.19 |
| Moussa Diabaté | 215 | 1.510 | 1.229 | 1.346 | 1.303 | -0.19 |
| Ben Saraf | 276 | 1.191 | 1.225 | 1.230 | 1.214 | -0.19 |

## Data

- 2025-26: 1193 games with xFG, 200,051 shots, 96,357 makes, 62,241 assisted makes (assister from NBA.com's live play-by-play). Passing totals for the odd/even test come from NBA.com one game date at a time.
- League average xFG 0.467; actual FG% 0.482.

### Versions of the estimate tried (odd/even test, best padding for each)

| xFG floor | Dribble moves left out | Extra makes toward league | Best padding | RMSE |
|---|---|---|---|---|
| 0.40 | yes | 50 | 6000 | 0.1537 |
| 0.40 | yes | 100 | 6000 | 0.1538 |
| 0.40 | yes | 25 | 6000 | 0.1538 |
| 0.30 | yes | 100 | 6000 | 0.1539 |
| 0.30 | yes | 50 | 4000 | 0.1541 |
| 0.30 | yes | 200 | 4000 | 0.1541 |
| 0.40 | yes | 200 | 4000 | 0.1541 |
| 0.20 | yes | 200 | 4000 | 0.1544 |
| 0.20 | yes | 100 | 4000 | 0.1545 |
| 0.30 | yes | 25 | 4000 | 0.1548 |
| 0.00 | yes | 200 | 4000 | 0.1548 |
| 0.20 | yes | 50 | 4000 | 0.1550 |
| 0.50 | yes | 200 | 3000 | 0.1550 |
| 0.50 | yes | 100 | 3000 | 0.1551 |
| 0.00 | yes | 100 | 3000 | 0.1552 |

