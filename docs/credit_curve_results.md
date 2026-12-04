# Credit curve fit — results

**Generated:** 2026-12-04 07:29 UTC  
**Scripts:** `scripts/analysis/credit_curve_data.py`, `credit_curve_fit.py`, `credit_curve_report.py`  
**Plan step:** 5 of `docs/2026-12-03_baseline_refinement_plan.md` (method described there)  
**Pairs:** 2150 stayers, 629 between-season movers, 291 in-season stint pairs (2013-14 to 2025-26). Noise factor φ = 2.0 (sensitivity φ = 1 and 3).

**Reading s(x):** x is volume minus position-expected volume, in league-average loads (0 = expected). s(x) is the share of the marginal play at that volume that follows the player when he changes teams, i.e. the player's share.

![Credit curves](../scripts/analysis/credit_curve_figures/credit_curves.png)

## 1. Player share by method

90% ranges from resampling players. Covariance ratio = average share, no curve assumed.

| Play type | Cov. ratio (between, adj.) | Cov. ratio (in-season) | Dispersion | Method 2 single share | Method 3 single-share equivalent (s at x = 0 … 2) | Curve beats a single share? (method 2 AIC gain) |
|---|---|---|---|---|---|---|
| Spot-Up | 0.82 (0.74–0.90) | 0.76 (0.65–0.88) | 0.83 (0.78–0.89) | 0.79 (0.72–0.85) | 0.75 / 0.75 / 0.75 | -2.1 |
| Off-Screen | 0.68 (0.55–0.85) | 0.63 (0.49–0.76) | 0.82 (0.76–0.89) | 0.65 (0.55–0.76) | 0.75 / 0.75 / 0.75 | -6.0 |
| Handoff | 0.63 (0.54–0.74) | 0.45 (0.32–0.58) | 0.79 (0.70–0.87) | 0.57 (0.47–0.66) | 0.63 / 0.64 / 0.66 | -6.0 |
| Roll and Pop | 0.60 (0.47–0.75) | 0.41 (0.27–0.56) | 0.77 (0.67–0.87) | 0.53 (0.44–0.61) | 0.58 / 0.58 / 0.58 | -6.0 |
| Open Rim (cut) | 0.83 (0.73–0.94) | 0.80 (0.66–0.94) | 0.91 (0.85–0.97) | 0.75 (0.68–0.83) | 0.87 / 0.87 / 0.88 | -6.0 |
| Putbacks | 0.89 (0.78–1.01) | 0.95 (0.79–1.12) | 0.93 (0.87–1.00) | 0.90 (0.80–1.00) | 0.94 / 0.95 / 0.96 | -1.7 |
| Transition | 0.87 (0.79–0.97) | 0.78 (0.65–0.93) | 0.97 (0.93–1.01) | 0.80 (0.73–0.86) | 0.81 / 0.81 / 0.81 | -5.6 |

AIC gain > ~4 would mean the data support a curve over a single share.

## 2. Fitted curves s(x)

| Play type | Method | x = -0.5 | x = +0.0 | x = +0.5 | x = +1.0 | x = +2.0 |
|---|---|---|---|---|---|---|
| Spot-Up | Method 2 | 0.74 (0.66–0.81) | 0.75 (0.69–0.82) | 0.82 (0.73–0.90) | 0.94 (0.81–0.98) | 1.00 (0.98–1.00) |
| Spot-Up | Method 3 | 0.75 (0.68–0.84) | 0.75 (0.68–0.84) | 0.75 (0.68–0.84) | 0.75 (0.68–0.84) | 0.75 (0.68–0.85) |
| Spot-Up | Method 3 (gamma) | 0.76 | 0.76 | 0.76 | 0.76 | 0.76 |
| Off-Screen | Method 2 | 0.65 (0.55–0.74) | 0.65 (0.55–0.75) | 0.65 (0.55–0.76) | 0.65 (0.55–0.78) | 0.65 (0.55–0.79) |
| Off-Screen | Method 3 | 0.75 (0.62–0.83) | 0.75 (0.62–0.83) | 0.75 (0.62–0.83) | 0.75 (0.62–0.83) | 0.75 (0.62–0.83) |
| Off-Screen | Method 3 (gamma) | 0.75 | 0.75 | 0.75 | 0.75 | 0.75 |
| Handoff | Method 2 | 0.57 (0.47–0.64) | 0.57 (0.47–0.64) | 0.57 (0.48–0.65) | 0.57 (0.48–0.66) | 0.57 (0.48–0.76) |
| Handoff | Method 3 | 0.62 (0.45–0.69) | 0.63 (0.45–0.69) | 0.64 (0.45–0.69) | 0.64 (0.45–0.70) | 0.66 (0.45–0.71) |
| Handoff | Method 3 (gamma) | 0.62 | 0.62 | 0.62 | 0.62 | 0.62 |
| Roll and Pop | Method 2 | 0.53 (0.43–0.61) | 0.53 (0.44–0.61) | 0.53 (0.44–0.61) | 0.53 (0.44–0.61) | 0.53 (0.45–0.66) |
| Roll and Pop | Method 3 | 0.58 (0.31–0.53) | 0.58 (0.32–0.53) | 0.58 (0.33–0.53) | 0.58 (0.34–0.53) | 0.58 (0.35–0.53) |
| Roll and Pop | Method 3 (gamma) | 0.49 | 0.49 | 0.49 | 0.49 | 0.49 |
| Open Rim (cut) | Method 2 | 0.75 (0.67–0.82) | 0.75 (0.68–0.82) | 0.75 (0.68–0.83) | 0.75 (0.68–0.87) | 0.75 (0.68–0.99) |
| Open Rim (cut) | Method 3 | 0.86 (0.70–0.93) | 0.87 (0.70–0.93) | 0.87 (0.70–0.93) | 0.87 (0.70–0.94) | 0.88 (0.70–0.94) |
| Open Rim (cut) | Method 3 (gamma) | 0.87 | 0.87 | 0.87 | 0.88 | 0.89 |
| Putbacks | Method 2 | 0.79 (0.66–0.92) | 0.85 (0.77–0.95) | 0.95 (0.81–0.99) | 0.99 (0.81–1.00) | 1.00 (0.81–1.00) |
| Putbacks | Method 3 | 0.94 (0.70–0.99) | 0.94 (0.70–0.99) | 0.95 (0.70–0.99) | 0.95 (0.70–1.00) | 0.96 (0.70–1.00) |
| Putbacks | Method 3 (gamma) | 0.95 | 0.95 | 0.95 | 0.96 | 0.96 |
| Transition | Method 2 | 0.79 (0.69–0.84) | 0.79 (0.71–0.85) | 0.81 (0.74–0.92) | 0.88 (0.75–0.98) | 1.00 (0.75–1.00) |
| Transition | Method 3 | 0.81 (0.73–0.87) | 0.81 (0.74–0.89) | 0.81 (0.76–0.90) | 0.81 (0.76–0.96) | 0.81 (0.78–0.98) |
| Transition | Method 3 (gamma) | 0.82 | 0.82 | 0.83 | 0.83 | 0.85 |

## 3. Sensitivity and robustness (method 2 single share unless noted)

| Play type | φ = 1 | φ = 2 (base) | φ = 3 | Cov. in-season φ = 1 / 2 / 3 | No role change (|Δpos| ≤ 0.5) | Between-season movers only | In-season movers only |
|---|---|---|---|---|---|---|---|
| Spot-Up | 0.76 | 0.79 | 0.81 | 0.67 / 0.76 / 0.88 | 0.84 | 0.83 | 0.68 |
| Off-Screen | 0.64 | 0.65 | 0.66 | 0.60 / 0.63 / 0.68 | 0.66 | 0.66 | 0.63 |
| Handoff | 0.52 | 0.57 | 0.61 | 0.41 / 0.45 / 0.51 | 0.56 | 0.65 | 0.47 |
| Roll and Pop | 0.49 | 0.53 | 0.56 | 0.38 / 0.41 / 0.45 | 0.55 | 0.59 | 0.44 |
| Open Rim (cut) | 0.73 | 0.75 | 0.77 | 0.69 / 0.80 / 0.96 | 0.79 | 0.80 | 0.66 |
| Putbacks | 0.87 | 0.90 | 0.92 | 0.83 / 0.95 / 1.11 | 0.97 | 0.90 | 0.89 |
| Transition | 0.76 | 0.80 | 0.83 | 0.66 / 0.78 / 0.96 | 0.80 | 0.83 | 0.73 |

## 4. Are movers and stayers the same population?

Noise-adjusted mean and SD of period-1 excess, by group.

| Play type | Stayers mean / SD | Between movers mean / SD | In-season movers mean / SD |
|---|---|---|---|
| Spot-Up | +0.03 / 0.37 | +0.08 / 0.39 | +0.04 / 0.33 |
| Off-Screen | +0.02 / 1.14 | +0.00 / 1.08 | -0.03 / 1.11 |
| Handoff | +0.02 / 0.73 | -0.07 / 0.74 | +0.01 / 0.86 |
| Roll and Pop | +0.03 / 0.75 | +0.02 / 0.70 | +0.05 / 0.73 |
| Open Rim (cut) | +0.08 / 0.61 | +0.00 / 0.57 | -0.04 / 0.50 |
| Putbacks | +0.06 / 0.67 | -0.01 / 0.73 | -0.03 / 0.63 |
| Transition | +0.05 / 0.38 | -0.04 / 0.34 | -0.04 / 0.35 |

## 5. Method 3 fitted parameters

κ = CV of true volume around expected; ρ = stayers' year-to-year persistence; ω = real year-to-year change (SD); ψ = new-team part for movers (SD); ω_in = within-season change for in-season movers (SD). Loss = weighted squared misfit of the matched moments (stage A: stayers + distribution; stage B: movers).

| Play type | κ | ρ | ω | ψ | ω_in | c stay / move / in-season | Loss A | Loss B |
|---|---|---|---|---|---|---|---|---|
| Spot-Up | 0.35 | 0.88 | 0.17 | 0.19 | 0.11 | -0.00 / +0.03 / +0.06 | 239 | 39 |
| Off-Screen | 0.97 | 1.02 | 0.40 | 0.25 | 0.00 | +0.01 / -0.01 / +0.01 | 207 | 157 |
| Handoff | 0.59 | 0.88 | 0.40 | 0.26 | 0.35 | +0.00 / +0.00 / +0.00 | 89 | 58 |
| Roll and Pop | 0.44 | 0.87 | 0.32 | 0.31 | 0.07 | +0.00 / -0.12 / +0.03 | 340 | 169 |
| Open Rim (cut) | 0.46 | 0.83 | 0.26 | 0.15 | 0.18 | +0.00 / +0.00 / -0.00 | 252 | 48 |
| Putbacks | 0.43 | 1.01 | 0.18 | 0.02 | 0.03 | -0.00 / -0.00 / -0.00 | 191 | 55 |
| Transition | 0.34 | 0.94 | 0.14 | 0.00 | 0.14 | -0.00 / -0.03 / +0.02 | 82 | 34 |

## 6. Recovery test

Simulated pairs use each real pair's possessions, expected volume and group, with method 3's fitted spread and stayer parameters and a new-team part of SD 0.2 for movers. Values are s(x) at x = -0.5, +0.0, +0.5, +1.0, +2.0.

| Play type | Truth | Rep | True s | Method 2 curve | Method 2 single share | Method 2 AIC gain | Method 3 curve |
|---|---|---|---|---|---|---|---|
| Putbacks | rising 0.2 → 0.9 | 1 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.18 / 0.33 / 0.70 / 0.92 / 0.97 | 0.60 | +57.9 | 0.30 / 0.45 / 0.61 / 0.72 / 0.80 |
| Putbacks | rising 0.2 → 0.9 | 2 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.14 / 0.26 / 0.55 / 0.72 / 0.76 | 0.45 | +30.5 | 0.24 / 0.40 / 0.55 / 0.66 / 0.72 |
| Putbacks | constant 0.7 | 1 | 0.70 / 0.70 / 0.70 / 0.70 / 0.70 | 0.56 / 0.60 / 0.73 / 0.83 / 0.86 | 0.70 | +3.2 | 0.69 / 0.71 / 0.73 / 0.73 / 0.74 |
| Off-Screen | rising 0.2 → 0.9 | 1 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.15 / 0.33 / 0.56 / 0.75 / 0.91 | 0.70 | +151.5 | 0.22 / 0.31 / 0.43 / 0.55 / 0.76 |
| Off-Screen | rising 0.2 → 0.9 | 2 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.43 / 0.44 / 0.47 / 0.63 / 0.98 | 0.72 | +81.1 | 0.38 / 0.49 / 0.60 / 0.70 / 0.82 |
| Off-Screen | constant 0.7 | 1 | 0.70 / 0.70 / 0.70 / 0.70 / 0.70 | 0.48 / 0.62 / 0.72 / 0.74 / 0.74 | 0.69 | +8.8 | 0.53 / 0.57 / 0.63 / 0.68 / 0.74 |
| Transition | rising 0.2 → 0.9 | 1 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.25 / 0.36 / 0.68 / 0.93 / 1.00 | 0.47 | +13.7 | 0.33 / 0.42 / 0.52 / 0.60 / 0.71 |
| Transition | rising 0.2 → 0.9 | 2 | 0.28 / 0.39 / 0.55 / 0.71 / 0.87 | 0.10 / 0.38 / 0.63 / 0.69 / 0.70 | 0.44 | +9.1 | 0.29 / 0.40 / 0.52 / 0.61 / 0.70 |
| Transition | constant 0.7 | 1 | 0.70 / 0.70 / 0.70 / 0.70 / 0.70 | 0.61 / 0.65 / 0.80 / 0.94 / 0.97 | 0.71 | -1.7 | 0.70 / 0.70 / 0.70 / 0.70 / 0.70 |

## 7. What the fitted shares do to Points Created

Points Created computed as in step 4: plays up to position-expected volume at the play type's own average; plays above earn credit per the curve (created plays = ∫₀ˣ s). **Main version = method 2 single share.** PC is Total PC (floor raising adj.).

### League-total shift, per 100 team possessions, vs current (A)

| Play type | B (s = 0) | C (step) | Method 2 single share | Method 2 curve | Method 3 curve | Cov. ratio single share | Single share, credit on every play |
|---|---|---|---|---|---|---|---|
| Spot-Up | +0.00 | +0.36 | +0.28 | +0.28 | +0.27 | +0.30 | +1.80 |
| Off-Screen | +0.00 | +0.12 | +0.08 | +0.08 | +0.09 | +0.08 | +0.20 |
| Handoff | +0.00 | +0.04 | +0.02 | +0.02 | +0.03 | +0.03 | +0.09 |
| Roll and Pop | +0.00 | +0.25 | +0.13 | +0.13 | +0.15 | +0.15 | +0.58 |
| Open Rim (cut) | +0.00 | +0.60 | +0.45 | +0.45 | +0.52 | +0.50 | +1.96 |
| Putbacks | -1.01 | -0.77 | -0.79 | -0.78 | -0.78 | -0.79 | -0.10 |
| Transition | -1.72 | -1.10 | -1.22 | -1.22 | -1.22 | -1.18 | +1.56 |
| **All seven** | -2.73 | -0.48 | -1.04 | -1.03 | -0.94 | -0.91 | +6.09 |

### Size of the change per player vs current (A), PC/75

| Play type | Method 2 single share: mean |Δ| | max |Δ| | Method 3: max |Δ| | Step C: max |Δ| |
|---|---|---|---|---|
| Spot-Up | 0.046 | 0.52 | 0.50 | 0.67 |
| Off-Screen | 0.010 | 0.34 | 0.39 | 0.52 |
| Handoff | 0.003 | 0.09 | 0.11 | 0.16 |
| Roll and Pop | 0.020 | 0.50 | 0.55 | 0.94 |
| Open Rim (cut) | 0.071 | 1.01 | 1.18 | 1.34 |
| Putbacks | 0.122 | 0.64 | 0.59 | 0.56 |
| Transition | 0.173 | 0.87 | 0.85 | 0.66 |
| **All seven** | 0.205 | 0.91 | 1.09 | 1.37 |

### Outliers: biggest changes vs current, Total PC/g

Range = PC under the 5th and 95th percentile of the bootstrapped single share.

**Spot-Up**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Chris Bosh | 2013-14 | 4.94 | 0.25 | 0.59 | 0.56–0.62 | 0.58 | 0.69 |
| DeMarcus Cousins | 2017-18 | 5.00 | 0.26 | 0.59 | 0.56–0.62 | 0.57 | 0.68 |
| Jaren Jackson Jr. | 2023-24 | 4.98 | -0.08 | 0.24 | 0.22–0.27 | 0.23 | 0.33 |
| Bam Adebayo | 2025-26 | 4.79 | 0.40 | 0.70 | 0.68–0.73 | 0.69 | 0.79 |
| Jaren Jackson Jr. | 2024-25 | 4.54 | 1.29 | 1.58 | 1.56–1.61 | 1.57 | 1.66 |
| Kristaps Porziņģis | 2019-20 | 4.99 | -0.50 | -0.23 | -0.26–-0.21 | -0.25 | -0.16 |
| Andrea Bargnani | 2013-14 | 5.00 | -1.63 | -1.37 | -1.40–-1.35 | -1.39 | -1.30 |
| Pero Antic | 2013-14 | 5.00 | -1.40 | -1.14 | -1.16–-1.12 | -1.15 | -1.07 |

**Off-Screen**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Klay Thompson | 2017-18 | 1.98 | 1.54 | 1.86 | 1.81–1.91 | 1.91 | 2.03 |
| Klay Thompson | 2015-16 | 2.20 | 2.59 | 2.87 | 2.82–2.91 | 2.91 | 3.01 |
| Klay Thompson | 2018-19 | 2.08 | 1.41 | 1.66 | 1.62–1.70 | 1.69 | 1.79 |
| JJ Redick | 2015-16 | 1.96 | 2.38 | 2.62 | 2.58–2.66 | 2.66 | 2.75 |
| Klay Thompson | 2016-17 | 2.25 | 1.95 | 2.18 | 2.15–2.22 | 2.22 | 2.31 |
| Klay Thompson | 2023-24 | 2.82 | -0.57 | -0.33 | -0.37–-0.30 | -0.30 | -0.21 |
| Stephen Curry | 2017-18 | 1.01 | 6.42 | 6.65 | 6.61–6.69 | 6.68 | 6.77 |
| Stephen Curry | 2020-21 | 1.00 | 6.78 | 6.97 | 6.94–7.00 | 7.00 | 7.07 |

**Handoff**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Avery Bradley | 2017-18 | 2.01 | -2.74 | -2.66 | -2.67–-2.65 | -2.65 | -2.60 |
| Zach LaVine | 2016-17 | 2.01 | 2.06 | 2.14 | 2.12–2.15 | 2.15 | 2.19 |
| JJ Redick | 2018-19 | 2.04 | 1.78 | 1.85 | 1.84–1.86 | 1.86 | 1.90 |
| Bradley Beal | 2013-14 | 1.93 | 0.61 | 0.68 | 0.67–0.69 | 0.69 | 0.73 |
| Isaiah Thomas | 2016-17 | 1.00 | 6.56 | 6.62 | 6.61–6.63 | 6.63 | 6.67 |
| JJ Redick | 2016-17 | 1.88 | 0.69 | 0.74 | 0.73–0.75 | 0.75 | 0.78 |
| Wayne Ellington | 2017-18 | 2.08 | 0.18 | 0.23 | 0.22–0.24 | 0.24 | 0.27 |
| JJ Redick | 2017-18 | 2.00 | 2.02 | 2.07 | 2.06–2.08 | 2.08 | 2.11 |

**Roll and Pop**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Nikola Vučević | 2023-24 | 4.92 | -0.63 | -0.17 | -0.25–-0.10 | -0.13 | 0.23 |
| Joel Embiid | 2022-23 | 5.00 | 4.31 | 4.73 | 4.66–4.79 | 4.77 | 5.11 |
| Nikola Vučević | 2021-22 | 5.00 | -1.51 | -1.12 | -1.18–-1.06 | -1.08 | -0.76 |
| Domantas Sabonis | 2019-20 | 4.47 | 0.50 | 0.89 | 0.82–0.95 | 0.93 | 1.23 |
| John Collins | 2019-20 | 4.47 | 1.60 | 1.93 | 1.88–1.98 | 1.97 | 2.23 |
| Alperen Sengun | 2023-24 | 5.00 | 1.18 | 1.47 | 1.42–1.51 | 1.50 | 1.72 |
| LaMarcus Aldridge | 2020-21 | 4.98 | -1.31 | -1.02 | -1.07–-0.98 | -0.99 | -0.77 |
| Anthony Davis | 2016-17 | 4.64 | 1.87 | 2.16 | 2.11–2.20 | 2.19 | 2.41 |

**Open Rim (cut)**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Amen Thompson | 2025-26 | 1.18 | 1.82 | 2.62 | 2.55–2.71 | 2.76 | 2.89 |
| Jarrett Allen | 2023-24 | 4.99 | 0.13 | 0.90 | 0.82–0.97 | 1.02 | 1.15 |
| Zion Williamson | 2019-20 | 4.08 | 0.67 | 1.39 | 1.33–1.47 | 1.52 | 1.63 |
| Evan Mobley | 2023-24 | 4.46 | 0.06 | 0.73 | 0.67–0.80 | 0.85 | 0.96 |
| Clint Capela | 2019-20 | 5.00 | -1.15 | -0.52 | -0.58–-0.46 | -0.42 | -0.32 |
| Ben Simmons | 2018-19 | 1.21 | 1.80 | 2.42 | 2.36–2.49 | 2.52 | 2.63 |
| Bam Adebayo | 2019-20 | 4.43 | 0.39 | 1.01 | 0.95–1.07 | 1.11 | 1.21 |
| Jarrett Allen | 2025-26 | 5.00 | 0.38 | 0.96 | 0.91–1.02 | 1.06 | 1.15 |

**Putbacks**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| DeAndre Jordan | 2014-15 | 5.00 | 0.54 | 0.02 | 0.01–0.03 | 0.03 | 0.03 |
| DeMarcus Cousins | 2014-15 | 4.99 | 1.20 | 0.68 | 0.67–0.69 | 0.69 | 0.69 |
| Andre Drummond | 2014-15 | 5.00 | -0.89 | -1.39 | -1.45–-1.33 | -1.36 | -1.33 |
| Nikola Vučević | 2014-15 | 4.89 | 1.35 | 0.88 | 0.88–0.89 | 0.89 | 0.89 |
| Andre Drummond | 2013-14 | 5.00 | -0.03 | -0.50 | -0.55–-0.45 | -0.47 | -0.45 |
| Andre Drummond | 2015-16 | 5.00 | -1.40 | -1.84 | -1.89–-1.80 | -1.82 | -1.80 |
| Joakim Noah | 2014-15 | 5.00 | -0.82 | -1.26 | -1.26–-1.26 | -1.26 | -1.26 |
| Andre Drummond | 2017-18 | 5.00 | -1.20 | -1.64 | -1.69–-1.59 | -1.61 | -1.59 |

**Transition**

| Player | Season | Pos. | Now (A) | Method 2 single share | Range | Method 3 | Step C |
|---|---|---|---|---|---|---|---|
| Russell Westbrook | 2014-15 | 1.31 | 4.46 | 3.64 | 3.53–3.74 | 3.66 | 3.96 |
| John Wall | 2013-14 | 1.00 | 3.58 | 2.80 | 2.74–2.84 | 2.80 | 2.95 |
| John Wall | 2014-15 | 1.06 | 3.88 | 3.13 | 3.07–3.18 | 3.14 | 3.30 |
| Stephen Curry | 2013-14 | 1.00 | 5.77 | 5.02 | 4.98–5.05 | 5.03 | 5.12 |
| Russell Westbrook | 2015-16 | 1.06 | 4.99 | 4.28 | 4.20–4.34 | 4.29 | 4.48 |
| Russell Westbrook | 2013-14 | 1.28 | 3.37 | 2.66 | 2.58–2.73 | 2.67 | 2.89 |
| Ty Lawson | 2013-14 | 1.24 | 3.51 | 2.80 | 2.76–2.84 | 2.81 | 2.93 |
| Brandon Jennings | 2013-14 | 1.00 | 1.83 | 1.13 | 1.09–1.16 | 1.14 | 1.23 |

## 8. Validation: are movers' numbers more stable?

Correlation of Total PC/75 with the same player's next season (Poss ≥ 600 both). A credit curve that separates player from context should make movers' numbers more repeatable.

1349 mover pairs, 2434 stayer pairs.

| Variant | Movers r | Stayers r |
|---|---|---|
| A. Current | 0.6150 | 0.7600 |
| B. s = 0 | 0.6213 | 0.7519 |
| C. Step | 0.5996 | 0.7509 |
| D. Step, no position | 0.5789 | 0.7417 |
| Method 2 single share | 0.6046 | 0.7507 |
| Method 2 curve | 0.6042 | 0.7508 |
| Method 3 curve | 0.6025 | 0.7502 |
| Cov. ratio single share | 0.6034 | 0.7509 |

