# Baseline averages and turnover rates — before and after

**Generated:** 2026-12-06 18:53 UTC  
**Script:** `scripts/analysis/baseline_averages_before_after.py`  
**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 8

## What changed

- **On-ball.** Every on-ball scoring and passing play is judged against one league average across all on-ball plays, points and turnovers alike. Before: each on-ball scoring play type against the higher of its own average and the Cleaning the Glass half-court average, passing against the half-court average, and turnovers against an 8.9% rate that left out miscellaneous plays.
- **Off-ball and putbacks.** Expected turnovers at each play type's own rate per scoring play, instead of the on-ball rate applied to all possessions.
- **Transition.** Average and turnover rate over scoring plus passing plays, instead of per possession with bad passes left in as scoring possessions.
- **Volume credit.** Extra and missing off-ball, putback and transition plays due to the player are valued against the on-ball average, after the turnover penalty on both sides. Before: against the half-court average, before turnovers.

## Season averages

Points per play, turnover rate per play, and net value after the turnover penalty. Transition before is per possession, as the old baseline used it.

| Season | On-ball points | On-ball TOV rate | On-ball net | CTG half court | Transition points | Transition TOV rate | Transition net | Transition before (points, TOV rate) |
|---|---|---|---|---|---|---|---|---|
| 2013-14 | 0.881 | 12.3% | 0.844 | 0.887 | 1.185 | 8.6% | 1.158 | 1.129, 12.6% |
| 2014-15 | 0.878 | 12.3% | 0.841 | 0.879 | 1.164 | 8.4% | 1.138 | 1.107, 12.2% |
| 2015-16 | 0.896 | 12.1% | 0.861 | 0.898 | 1.165 | 8.8% | 1.139 | 1.106, 12.9% |
| 2016-17 | 0.926 | 11.8% | 0.892 | 0.926 | 1.163 | 8.7% | 1.137 | 1.104, 12.7% |
| 2017-18 | 0.934 | 12.2% | 0.899 | 0.934 | 1.155 | 9.2% | 1.129 | 1.093, 13.0% |
| 2018-19 | 0.964 | 11.7% | 0.931 | 0.947 | 1.165 | 9.1% | 1.139 | 1.098, 12.7% |
| 2019-20 | 0.984 | 11.9% | 0.950 | 0.952 | 1.188 | 8.9% | 1.162 | 1.111, 12.4% |
| 2020-21 | 1.004 | 11.6% | 0.970 | 0.969 | 1.199 | 8.5% | 1.174 | 1.122, 12.0% |
| 2021-22 | 0.989 | 11.6% | 0.954 | 0.956 | 1.201 | 8.4% | 1.176 | 1.127, 11.9% |
| 2022-23 | 1.023 | 11.7% | 0.987 | 0.984 | 1.214 | 8.4% | 1.188 | 1.138, 11.7% |
| 2023-24 | 1.030 | 11.7% | 0.995 | 0.987 | 1.222 | 8.0% | 1.198 | 1.145, 11.4% |
| 2024-25 | 1.020 | 11.9% | 0.983 | 0.978 | 1.213 | 8.5% | 1.187 | 1.131, 11.9% |
| 2025-26 | 1.024 | 12.2% | 0.984 | 0.981 | 1.223 | 8.6% | 1.195 | 1.139, 12.1% |
| 2026-27 | 1.007 | 12.8% | 0.964 | 0.960 | 1.195 | 8.7% | 1.165 | 1.120, 12.6% |

## League totals by category

Points per team game (sum of PC over all players ÷ team games). After the change each category nets to zero; on-ball keeps a small remainder from passing padding and players with passing but no on-ball scoring row. Floor raising PC is unchanged and not included.

| Season | On-ball before | after | Off-ball: Space before | after | Off-ball: Partner before | after | Off-ball: Crash before | after | Transition before | after | Total before | after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2013-14 | -1.09 | +0.13 | +0.45 | +0.00 | +0.12 | -0.00 | +0.22 | +0.00 | +1.14 | +0.00 | +0.84 | +0.14 |
| 2014-15 | -0.75 | +0.11 | +0.49 | -0.00 | +0.14 | +0.00 | +0.23 | -0.00 | +1.18 | +0.00 | +1.29 | +0.11 |
| 2015-16 | -0.67 | +0.15 | +0.47 | +0.00 | +0.15 | +0.00 | +0.22 | +0.00 | +1.24 | +0.00 | +1.41 | +0.16 |
| 2016-17 | -0.71 | +0.15 | +0.48 | +0.00 | +0.15 | +0.00 | +0.21 | +0.00 | +1.23 | +0.00 | +1.35 | +0.14 |
| 2017-18 | -0.55 | +0.08 | +0.44 | -0.02 | +0.14 | -0.00 | +0.20 | +0.00 | +1.36 | +0.00 | +1.57 | +0.05 |
| 2018-19 | +0.49 | -0.01 | +0.45 | -0.00 | +0.14 | +0.00 | +0.19 | +0.00 | +1.58 | +0.00 | +2.87 | +0.00 |
| 2019-20 | +1.58 | -0.05 | +0.42 | -0.00 | +0.12 | +0.00 | +0.17 | +0.00 | +1.72 | -0.00 | +4.03 | -0.04 |
| 2020-21 | +1.82 | -0.06 | +0.49 | -0.00 | +0.14 | +0.00 | +0.18 | +0.00 | +1.78 | -0.00 | +4.45 | -0.04 |
| 2021-22 | +1.58 | -0.03 | +0.52 | -0.00 | +0.14 | +0.00 | +0.19 | +0.00 | +1.77 | +0.00 | +4.23 | -0.02 |
| 2022-23 | +1.84 | -0.03 | +0.46 | -0.00 | +0.12 | -0.00 | +0.18 | +0.00 | +1.94 | -0.00 | +4.56 | -0.03 |
| 2023-24 | +2.27 | -0.05 | +0.46 | +0.00 | +0.15 | +0.00 | +0.18 | -0.00 | +1.64 | +0.00 | +4.74 | -0.04 |
| 2024-25 | +2.14 | -0.04 | +0.53 | -0.00 | +0.15 | +0.00 | +0.20 | -0.00 | +2.20 | -0.00 | +5.25 | -0.03 |
| 2025-26 | +2.04 | -0.08 | +0.57 | -0.00 | +0.14 | -0.00 | +0.21 | +0.00 | +2.15 | +0.00 | +5.15 | -0.05 |
| 2026-27 | +1.84 | -0.12 | +0.59 | +0.00 | +0.14 | +0.00 | +0.19 | +0.00 | +1.83 | +0.00 | +4.84 | +0.01 |

## 2024-25, qualified players (Poss ≥ 600)

`Total PC/75 (floor raising adj.)`, 431 players. Mean change -0.77, SD of change 0.29, largest gain -0.19, largest loss -1.72. Rank correlation before/after 0.989.

Average change by on-ball volume (On-ball Plays/75):

| On-ball plays per 75 | Players | Mean change | On-ball | Off-ball | Transition |
|---|---|---|---|---|---|
| 0–5 | 104 | -0.53 | -0.08 | -0.11 | -0.22 |
| 5–10 | 152 | -0.64 | -0.21 | -0.15 | -0.29 |
| 10–15 | 72 | -0.80 | -0.35 | -0.12 | -0.32 |
| 15–20 | 52 | -1.04 | -0.52 | -0.12 | -0.40 |
| 20–25 | 36 | -1.20 | -0.66 | -0.12 | -0.41 |
| 25–+ | 15 | -1.41 | -0.87 | -0.08 | -0.46 |

**Largest losses**

| Player | Tm | Before | After | Change | On-ball | Space | Partner | Crash | Transition |
|---|---|---|---|---|---|---|---|---|---|
| Trae Young | ATL | +3.95 | +2.23 | -1.72 | -1.12 | -0.02 | -0.03 | -0.01 | -0.54 |
| LaMelo Ball | CHA | +3.07 | +1.38 | -1.69 | -0.95 | -0.11 | -0.04 | -0.01 | -0.58 |
| Ja Morant | MEM | +2.77 | +1.11 | -1.66 | -0.87 | -0.09 | +0.00 | -0.02 | -0.69 |
| Cade Cunningham | DET | +4.57 | +3.04 | -1.53 | -0.91 | -0.02 | -0.06 | -0.02 | -0.52 |
| Shai Gilgeous-Alexander | OKC | +8.31 | +6.79 | -1.52 | -0.88 | -0.03 | -0.00 | -0.02 | -0.58 |
| James Harden | LAC | +4.68 | +3.21 | -1.47 | -0.99 | -0.01 | -0.01 | +0.00 | -0.46 |
| Stephen Curry | GSW | +5.38 | +3.96 | -1.42 | -0.68 | -0.17 | -0.05 | -0.04 | -0.48 |
| Jalen Brunson | NYK | +6.37 | +4.96 | -1.41 | -0.83 | -0.06 | -0.02 | -0.01 | -0.48 |
| Darius Garland | CLE | +6.68 | +5.29 | -1.39 | -0.78 | -0.10 | -0.03 | -0.01 | -0.48 |
| Immanuel Quickley | TOR | +3.80 | +2.42 | -1.39 | -0.66 | -0.08 | -0.04 | -0.01 | -0.59 |
| Damian Lillard | MIL | +5.79 | +4.40 | -1.38 | -0.83 | -0.05 | -0.04 | -0.00 | -0.46 |
| Tyrese Maxey | PHI | +4.78 | +3.41 | -1.37 | -0.73 | -0.08 | -0.03 | -0.00 | -0.52 |

**Smallest losses**

| Player | Tm | Before | After | Change | On-ball | Space | Partner | Crash | Transition |
|---|---|---|---|---|---|---|---|---|---|
| Trey Jemison III | LAL | +0.00 | -0.19 | -0.19 | +0.00 | +0.01 | -0.02 | -0.04 | -0.03 |
| Kai Jones | DAL | +0.81 | +0.61 | -0.20 | +0.00 | +0.00 | +0.01 | -0.01 | -0.11 |
| Jericho Sims | MIL | -2.19 | -2.39 | -0.20 | -0.13 | +0.01 | +0.00 | -0.04 | -0.05 |
| Thomas Bryant | IND | +0.07 | -0.16 | -0.23 | -0.11 | -0.00 | -0.05 | -0.07 | +0.00 |
| Ivica Zubac | LAC | +1.67 | +1.42 | -0.25 | +0.06 | +0.02 | -0.05 | -0.12 | -0.15 |
| Orlando Robinson | TOR | -0.39 | -0.65 | -0.26 | -0.19 | +0.01 | -0.07 | +0.02 | -0.02 |
| Jusuf Nurkic | CHA | -1.62 | -1.91 | -0.29 | -0.08 | -0.03 | -0.07 | -0.02 | -0.10 |
| Jaden Springer | UTA | +0.68 | +0.39 | -0.29 | +0.00 | -0.05 | +0.00 | +0.00 | -0.03 |
| Torrey Craig | BOS | +0.53 | +0.22 | -0.30 | +0.00 | -0.07 | +0.01 | +0.01 | -0.17 |
| Alex Len | LAL | +0.39 | +0.08 | -0.31 | +0.00 | +0.01 | +0.01 | -0.07 | -0.03 |
| Jonas Valanciunas | SAC | +0.27 | -0.05 | -0.32 | -0.05 | -0.01 | -0.07 | -0.07 | -0.11 |
| KJ Martin | UTA | +1.15 | +0.83 | -0.32 | +0.00 | -0.00 | -0.00 | -0.04 | -0.18 |

**Top 20 after the change**

| Rank | Player | Tm | After | Before | Rank before |
|---|---|---|---|---|---|
| 1 | Nikola Jokic | DEN | +9.24 | +10.09 | 1 |
| 2 | Tyrese Haliburton | IND | +6.80 | +8.11 | 3 |
| 3 | Shai Gilgeous-Alexander | OKC | +6.79 | +8.31 | 2 |
| 4 | Giannis Antetokounmpo | MIL | +5.90 | +6.98 | 4 |
| 5 | Darius Garland | CLE | +5.29 | +6.68 | 5 |
| 6 | Jalen Brunson | NYK | +4.96 | +6.37 | 6 |
| 7 | Ty Jerome | CLE | +4.83 | +5.98 | 7 |
| 8 | Damian Lillard | MIL | +4.40 | +5.79 | 8 |
| 9 | Chris Paul | SAS | +4.16 | +5.27 | 10 |
| 10 | Stephen Curry | GSW | +3.96 | +5.38 | 9 |
| 11 | Luka Doncic | LAL | +3.83 | +5.06 | 11 |
| 12 | Tyus Jones | PHX | +3.76 | +4.79 | 12 |
| 13 | Kevin Durant | PHX | +3.55 | +4.50 | 21 |
| 14 | Khris Middleton | WAS | +3.45 | +4.21 | 23 |
| 15 | Tyrese Maxey | PHI | +3.41 | +4.78 | 13 |
| 16 | LeBron James | LAL | +3.38 | +4.62 | 17 |
| 17 | T.J. McConnell | IND | +3.36 | +4.72 | 14 |
| 18 | Jimmy Butler III | GSW | +3.31 | +4.07 | 26 |
| 19 | Tyler Herro | MIA | +3.31 | +4.58 | 18 |
| 20 | Donovan Mitchell | CLE | +3.28 | +4.65 | 16 |

## 2025-26, qualified players (Poss ≥ 600)

`Total PC/75 (floor raising adj.)`, 427 players. Mean change -0.80, SD of change 0.30, largest gain -0.13, largest loss -1.70. Rank correlation before/after 0.990.

Average change by on-ball volume (On-ball Plays/75):

| On-ball plays per 75 | Players | Mean change | On-ball | Off-ball | Transition |
|---|---|---|---|---|---|
| 0–5 | 100 | -0.52 | -0.08 | -0.11 | -0.20 |
| 5–10 | 155 | -0.67 | -0.21 | -0.16 | -0.30 |
| 10–15 | 66 | -0.84 | -0.34 | -0.15 | -0.35 |
| 15–20 | 61 | -1.06 | -0.54 | -0.12 | -0.40 |
| 20–25 | 28 | -1.23 | -0.67 | -0.12 | -0.44 |
| 25–+ | 17 | -1.40 | -0.87 | -0.09 | -0.44 |

**Largest losses**

| Player | Tm | Before | After | Change | On-ball | Space | Partner | Crash | Transition |
|---|---|---|---|---|---|---|---|---|---|
| Ja Morant | MEM | +2.07 | +0.38 | -1.70 | -1.05 | -0.05 | -0.02 | -0.01 | -0.56 |
| LaMelo Ball | CHA | +5.28 | +3.66 | -1.63 | -0.97 | -0.14 | -0.04 | -0.01 | -0.47 |
| Cade Cunningham | DET | +5.11 | +3.49 | -1.62 | -0.97 | -0.05 | -0.03 | -0.02 | -0.55 |
| Luka Doncic | LAL | +7.41 | +5.91 | -1.50 | -0.85 | -0.09 | -0.00 | -0.02 | -0.53 |
| Ty Jerome | MEM | +8.50 | +7.00 | -1.50 | -0.98 | -0.06 | -0.01 | +0.01 | -0.45 |
| Dejounte Murray | NOP | +2.93 | +1.46 | -1.48 | -0.89 | -0.08 | +0.01 | +0.01 | -0.52 |
| Josh Giddey | CHI | +2.52 | +1.05 | -1.47 | -0.88 | -0.07 | -0.01 | -0.02 | -0.48 |
| Donovan Mitchell | CLE | +5.53 | +4.09 | -1.44 | -0.78 | -0.08 | -0.03 | -0.01 | -0.54 |
| Shai Gilgeous-Alexander | OKC | +9.00 | +7.56 | -1.43 | -0.89 | -0.02 | -0.00 | -0.02 | -0.50 |
| Tyrese Maxey | PHI | +5.21 | +3.78 | -1.43 | -0.71 | -0.09 | -0.03 | -0.02 | -0.57 |
| T.J. McConnell | IND | +6.30 | +4.88 | -1.43 | -0.96 | -0.03 | +0.00 | -0.02 | -0.42 |
| Cole Anthony | MIL | -0.23 | -1.62 | -1.40 | -0.94 | -0.06 | +0.01 | +0.01 | -0.41 |

**Smallest losses**

| Player | Tm | Before | After | Change | On-ball | Space | Partner | Crash | Transition |
|---|---|---|---|---|---|---|---|---|---|
| Marvin Bagley III | DAL | -0.64 | -0.77 | -0.13 | -0.13 | +0.00 | +0.00 | +0.00 | +0.00 |
| Leonard Miller | CHI | +0.43 | +0.27 | -0.17 | +0.00 | -0.02 | +0.00 | +0.00 | -0.09 |
| Jeremiah Robinson-Earl | DAL | +0.05 | -0.13 | -0.18 | +0.00 | +0.01 | +0.00 | -0.05 | -0.02 |
| Micah Potter | IND | +0.22 | +0.01 | -0.21 | -0.11 | +0.00 | -0.05 | -0.05 | +0.00 |
| Christian Koloko | ATL | -1.05 | -1.27 | -0.21 | +0.00 | +0.01 | -0.02 | -0.06 | -0.04 |
| Nick Richards | CHI | -3.58 | -3.81 | -0.24 | -0.11 | +0.01 | -0.01 | -0.07 | -0.06 |
| Maxi Kleber | LAL | -1.85 | -2.11 | -0.25 | -0.18 | -0.05 | -0.02 | -0.01 | +0.00 |
| Precious Achiuwa | SAC | -0.42 | -0.70 | -0.28 | -0.12 | +0.00 | -0.03 | -0.12 | +0.00 |
| Ivica Zubac | IND | +0.15 | -0.13 | -0.28 | +0.00 | +0.00 | -0.04 | -0.11 | -0.12 |
| Guerschon Yabusele | CHI | -2.04 | -2.35 | -0.31 | -0.11 | -0.05 | -0.05 | -0.00 | -0.10 |
| Taylor Hendricks | MEM | -1.66 | -1.97 | -0.31 | -0.10 | -0.05 | -0.03 | -0.01 | -0.12 |
| Amir Coffey | PHX | +0.28 | -0.03 | -0.31 | +0.00 | -0.06 | -0.01 | +0.01 | -0.13 |

**Top 20 after the change**

| Rank | Player | Tm | After | Before | Rank before |
|---|---|---|---|---|---|
| 1 | Nikola Jokic | DEN | +8.41 | +9.33 | 1 |
| 2 | Shai Gilgeous-Alexander | OKC | +7.56 | +9.00 | 2 |
| 3 | Ty Jerome | MEM | +7.00 | +8.50 | 3 |
| 4 | Luka Doncic | LAL | +5.91 | +7.41 | 4 |
| 5 | Jamal Murray | DEN | +5.39 | +6.71 | 5 |
| 6 | Giannis Antetokounmpo | MIL | +5.26 | +6.32 | 6 |
| 7 | Kawhi Leonard | LAC | +5.08 | +6.26 | 8 |
| 8 | T.J. McConnell | IND | +4.88 | +6.30 | 7 |
| 9 | Cam Spencer | MEM | +4.62 | +5.73 | 9 |
| 10 | James Harden | CLE | +4.28 | +5.56 | 10 |
| 11 | Donovan Mitchell | CLE | +4.09 | +5.53 | 11 |
| 12 | Jimmy Butler III | GSW | +4.08 | +5.11 | 17 |
| 13 | Stephen Curry | GSW | +3.90 | +5.27 | 14 |
| 14 | Jalen Brunson | NYK | +3.89 | +5.27 | 13 |
| 15 | Tyrese Maxey | PHI | +3.78 | +5.21 | 15 |
| 16 | Kevin Durant | HOU | +3.73 | +4.82 | 19 |
| 17 | Trae Young | WAS | +3.67 | +5.02 | 18 |
| 18 | LaMelo Ball | CHA | +3.66 | +5.28 | 12 |
| 19 | Cade Cunningham | DET | +3.49 | +5.11 | 16 |
| 20 | Tre Jones | CHI | +3.44 | +4.66 | 20 |
