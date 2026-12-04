# TOV Regression Results

**Date:** 2026-04-16  
**Data:** `assets/data/regression/tov_regression_data.csv` (13 seasons, 2013-14 through 2025-26)  
**Filter:** ≥600 possessions played, ≥10 HC plays (regression 1), ≥5 TR plays (regression 2)

## Setup

Two OLS regressions, each run pooled across all seasons and per-season:

| | X (independent) | Y (dependent) |
|---|---|---|
| Regression 1 (HC) | HC playmaking plays/g | HC playmaking TOV% |
| Regression 2 (TR) | TR playmaking plays/g | TR playmaking TOV% |

HC playmaking plays/g = `hc_pm_plays / GP`  
HC playmaking TOV% = `hc_pm_tov / hc_pm_plays`  
(same structure for TR)

Scripts: `scripts/build_regression_data.py`, `scripts/analyze_tov_regressions.py`

---

## Regression 1 — HC Playmaking TOV% ~ HC Plays/g

**Pooled:** intercept=0.1567, coef=-0.00461, R²=0.0826 (n=5,238, mean plays/g=4.27, mean TOV%=0.137)

| Season | n | Intercept | Coef | R² | Mean plays/g | Mean TOV% |
|---|---|---|---|---|---|---|
| 2013-14 | 377 | 0.1636 | -0.00558 | 0.1071 | 4.37 | 0.139 |
| 2014-15 | 389 | 0.1660 | -0.00580 | 0.1117 | 4.37 | 0.141 |
| 2015-16 | 390 | 0.1579 | -0.00426 | 0.0970 | 4.31 | 0.140 |
| 2016-17 | 388 | 0.1614 | -0.00497 | 0.1082 | 4.27 | 0.140 |
| 2017-18 | 391 | 0.1609 | -0.00466 | 0.0710 | 4.21 | 0.141 |
| 2018-19 | 405 | 0.1580 | -0.00480 | 0.0672 | 4.11 | 0.138 |
| 2019-20 | 392 | 0.1524 | -0.00406 | 0.0733 | 4.25 | 0.135 |
| 2020-21 | 406 | 0.1490 | -0.00352 | 0.0669 | 4.32 | 0.134 |
| 2021-22 | 426 | 0.1462 | -0.00327 | 0.0565 | 4.32 | 0.132 |
| 2022-23 | 408 | 0.1447 | -0.00356 | 0.0775 | 4.24 | 0.130 |
| 2023-24 | 415 | 0.1620 | -0.00551 | 0.0767 | 4.12 | 0.139 |
| 2024-25 | 427 | 0.1543 | -0.00432 | 0.0727 | 4.33 | 0.136 |
| 2025-26 | 424 | 0.1636 | -0.00597 | 0.1197 | 4.32 | 0.138 |

### Predicted TOV% at plays/g percentiles (pooled model)

| Percentile | HC plays/g | Predicted TOV% |
|---|---|---|
| 10th | 1.26 | 15.09% |
| 25th | 1.93 | 14.78% |
| 50th | 3.16 | 14.21% |
| 75th | 5.68 | 13.05% |
| 90th | 9.08 | 11.48% |
| 99th | 15.23 | 8.65% |

### Notes
- Negative coefficient is consistent across all 13 seasons — higher-volume HC passers run a lower TOV rate.
- Pooled formula: TOV% ≈ 15.67% − 0.461pp per additional HC play/g
- R² ~0.08 pooled: volume explains a modest but real share of TOV rate variance; most spread is player-specific skill.
- Range from 10th to 99th percentile: ~6.4pp predicted TOV rate difference.

---

## Regression 2 — TR Playmaking TOV% ~ TR Plays/g

**Pooled:** intercept=0.1375, coef=-0.00586, R²=0.0026 (n=4,393, mean plays/g=0.89, mean TOV%=0.132)

| Season | n | Intercept | Coef | R² | Mean plays/g | Mean TOV% |
|---|---|---|---|---|---|---|
| 2013-14 | 298 | 0.1312 | -0.01030 | 0.0106 | 0.91 | 0.122 |
| 2014-15 | 321 | 0.1297 | -0.00703 | 0.0040 | 0.86 | 0.124 |
| 2015-16 | 321 | 0.1301 | -0.00250 | 0.0006 | 0.86 | 0.128 |
| 2016-17 | 325 | 0.1430 | -0.00921 | 0.0070 | 0.83 | 0.135 |
| 2017-18 | 336 | 0.1412 | -0.00055 | 0.0000 | 0.83 | 0.141 |
| 2018-19 | 345 | 0.1492 | -0.00641 | 0.0023 | 0.84 | 0.144 |
| 2019-20 | 329 | 0.1573 | -0.01636 | 0.0164 | 0.87 | 0.143 |
| 2020-21 | 345 | 0.1463 | -0.01042 | 0.0067 | 0.88 | 0.137 |
| 2021-22 | 364 | 0.1289 | +0.00010 | 0.0000 | 0.90 | 0.129 |
| 2022-23 | 361 | 0.1457 | -0.01282 | 0.0125 | 0.88 | 0.134 |
| 2023-24 | 304 | 0.1298 | -0.00719 | 0.0036 | 0.95 | 0.123 |
| 2024-25 | 374 | 0.1183 | +0.01154 | 0.0096 | 0.94 | 0.129 |
| 2025-26 | 370 | 0.1281 | +0.00073 | 0.0000 | 0.94 | 0.129 |

### Notes
- R² ≈ 0.003 pooled — TR playmaking TOV% has essentially no linear relationship with TR playmaking volume.
- Coefficient sign flips across seasons (7 negative, 3 positive, 3 near zero). No stable direction.
- Conclusion: transition playmaking volume is not a useful predictor of transition playmaking TOV rate.
