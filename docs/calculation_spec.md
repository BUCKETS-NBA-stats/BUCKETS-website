# BUCKETS Calculation Spec

**Purpose:** Blueprint for the Python pipeline that transforms raw NBA data into the season CSV for the BUCKETS website.
**Last updated:** December 2026
**Scope:** All calculations are per-season. League averages and sums refer to one season. Regular season only for now; playoffs later.

---

## What the baselines measure

Every possession is judged against what it would otherwise have been worth. That covers two questions:

- **Situation difficulty.** What would a typical team score in this kind of possession? For off-ball play types, putbacks and transition, we use the play type's league average. For on-ball plays (ISO, PNRBH, Post-Up, Misc and half-court playmaking), which are interchangeable ways of attacking a set defense, we use one league average across all on-ball plays.
- **Opportunity cost.** If this player hadn't used the possession, what would his team have done with it instead? On-ball plays answer this with the on-ball volume part (Phase 5): a player who takes more on-ball plays than a random player pushes out his teammates' weakest options, and one who takes fewer leaves plays for the team's best remaining options. Off-ball play types, putbacks and transition answer it with the volume credit (Phases 1 and 4): plays beyond the volume expected for a player's position are partly his own doing, and his share of them is valued against the on-ball average (the on-ball play each one displaced) instead of the play type's average.

All averages and turnover rates are per scoring or playmaking play: a player's bad-pass turnovers count as playmaking plays (his own PBPStats split), the rest as scoring plays. Points and baselines are compared after the turnover penalty, so each category nets to zero across the league. The on-ball volume part is centred so it also nets to zero.

---

## Constants & Parameters

All tunable values in one place. In Python, these live in a config dict.

### League-wide averages (from Cleaning the Glass)

Season-specific values sourced from Cleaning the Glass. The numbers below are 2025-26 placeholders.

| Name | Value | Description |
|------|-------|-------------|
| CTG_HC_PPP | 0.979 | League average half court PPP. Used only in TR_PPP_RATIO, to estimate transition playmaking quality |
| CTG_OREB_PCT | 0.295 | League average offensive rebound % |
| CTG_PUTBACK_PPP | 1.114 | Putback PPP |
| CTG_TOV_PENALTY | `= -CTG_OREB_PCT * CTG_PUTBACK_PPP` → ≈ -0.329 | Expected lost points per turnover (missed Oreb opportunity) |

### Passing & playmaking parameters

| Name | Value | Description |
|------|-------|-------------|
| PCT_FT_AST_NO_SHOT | 0.2 | Fraction of FT assists without a shot attempt |
| LG_AVG_PP_FT_AST | 1.7 | Average points per FT assist |
| PCT_AST_PTS_IN_PA | computed per season | Fraction of AST PTS Created from ≤1 dribble shots (computed per season from tracking shot data) |
| LG_AVG_PPPA | `= SUM(Playmaking Pts) / SUM(Playmaking Plays ex TOV)` | League average points per playmaking action (computed from data) |
| PADDING_VOLUME | 400 | Pseudo-observations for padded PPPA (seasons before XFG_FIRST_SEASON) |
| XFG_FIRST_SEASON | 2025-26 | First season with NBA.com per-shot xFG; from here on padded PPPA uses the shot-quality target |
| XFG_PADDING_VOLUME | 600 | Pseudo-observations for padded PPPA, shot-quality target |
| XFG_FLOOR | 0.40 | xFG below this counts as this in the shot-quality estimate |
| XFG_PRIOR_MAKES | 50 | Extra assisted makes at the league's shot quality in the shot-quality estimate |
| XFG_DRIBBLE_WORDS | pullup, step back, driving, fadeaway, turnaround, floating | Play-by-play shot descriptors left out of the shot-quality estimate (shots after a dribble move) |
| SQ_CLOSE_FT | 10 | Passer/shooter split: shots inside this distance are one kind of shot; farther jump shots are catch-and-shoot (twos and threes apart) |
| SQ_PUTBACK_WORDS | tip, putback | Passer/shooter split: descriptors left out (putbacks) |
| HC_CLAMP_MAX | 0.86859 | Upper bound for half-court scoring % |
| HC_CLAMP_MIN | 0.7234 | Lower bound for half-court scoring % |

### HC / Transition playmaking regression coefficients

| Name | Value | Used in |
|------|-------|---------|
| HC_REG_INTERCEPT | -165.3686815 | HC playmaking plays regression |
| HC_REG_PLAYMAKING | 0.815899448 | ... coefficient on total playmaking plays |
| HC_REG_OBS | 0.025486432 | ... coefficient on on-ball scoring plays |
| HC_REG_HCPCT | 208.2506342 | ... coefficient on clamped HC% |
| TR_REG_INTERCEPT | 171.1093094 | Transition playmaking plays regression |
| TR_REG_TRANSITION | 0.015129861 | ... coefficient on transition scoring plays |
| TR_REG_PLAYMAKING | 0.166406246 | ... coefficient on total playmaking plays |
| TR_REG_HCPCT | -215.8731256 | ... coefficient on clamped HC% |

### On-ball volume part

| Name | Value | Description |
|------|-------|-------------|
| OB_VOLUME_CURVE | (0.5509, −0.8204, 0.4994, −0.1313) | Value of a team's k-th on-ball play per 75 vs the on-ball average, from least to most efficient option: cubic in q = k ÷ team load, highest power first. Fitted on 2013-14 to 2025-26 player-seasons with 50+ on-ball plays, luck removed (his gap from the average for his volume over up to three seasons, weighted by plays × 1, 0.7, 0.5), each counted by its possessions (`scripts/analysis/onball_volume_analysis.py`) |
| OB_VOLUME_SHARE | 0.93 | Share of his extra or missing on-ball plays due to him (players who change teams vs players who stay, same script) |

### Volume credit (off-ball play types, putbacks, transition)

Source: `docs/2026-12-03_baseline_refinement_plan.md`, steps 3 and 5. Code: `scripts/calculate/volume_baseline.py`.

**Player's share of volume** (VOLUME_SHARE): how much of a play type's volume follows a player when he changes teams. One share per play type, the same at every volume.

| Play type | Share |
|-----------|-------|
| Spot-Up | 0.79 |
| Off-Screen | 0.65 |
| Handoff | 0.57 |
| Roll and Pop | 0.53 |
| Open Rim (cut) | 0.75 |
| Putbacks | 0.90 |
| Transition | 0.80 |

**Expected volume by position** (EXP_VOLUME_COEFS): a cubic in the Basketball-Reference position index (1.0 = pure PG, 5.0 = pure C) giving volume as a multiple of the league rate, fitted on 2013-14 to 2025-26 (Poss ≥ 600, weighted by possessions). Coefficients are in `config.py`. Values at each position:

| Play type | PG (1) | SG (2) | SF (3) | PF (4) | C (5) |
|-----------|--------|--------|--------|--------|-------|
| Spot-Up | 0.90 | 1.11 | 1.30 | 1.18 | 0.46 |
| Off-Screen | 0.66 | 1.70 | 1.48 | 0.75 | 0.24 |
| Handoff | 1.36 | 1.74 | 1.27 | 0.51 | 0.05 |
| Roll and Pop | 0.09 | 0.05 | 0.35 | 1.41 | 3.52 |
| Open Rim (cut) | 0.29 | 0.54 | 0.72 | 1.22 | 2.45 |
| Putbacks | 0.22 | 0.41 | 0.61 | 1.25 | 2.78 |
| Transition | 1.46 | 1.17 | 1.05 | 0.90 | 0.48 |

| Name | Value | Description |
|------|-------|-------------|
| EXP_RATIO_FLOOR | 0.05 | Lowest expected volume, as a multiple of the league rate |
| MISSING_MIN_EXPECTED | 20 | A missing play-type row with this many expected plays or more may be a data gap (see Phase 1) |
| COVERAGE_MIN_POSS | 600 | Players used for the season's median play-type coverage |
| COVERAGE_MIN_PLAYERS | 50 | Below this many such players (early season), the median uses every player with possessions |

### Computed parameters (derived during pipeline execution)

These depend on the data and are computed at specific points in the pipeline. Listed here for reference; see the computation order for when each becomes available.

| Name | Formula | Computed after |
|------|---------|----------------|
| OB_AVG_PPP | `= (SUM(ISO + PNRBH + Post-Up + Misc PTS) + SUM(Est. HC playmaking points)) / (SUM(ISO + PNRBH + Post-Up + Misc Scoring Plays) + SUM(est HC playmaking plays (final)))` — on-ball average | Phase 3b |
| OB_TOV_RATE | `= (SUM(ISO + PNRBH + Post-Up + Misc Scoring TOVs) + SUM(HC Playmaking TOVs)) / (same plays as OB_AVG_PPP)` | Phase 3b |
| OB_NET_PPP | `= OB_AVG_PPP + CTG_TOV_PENALTY * OB_TOV_RATE` — on-ball average after the turnover penalty | Phase 3b |
| lg_tr_avg_ppp | `= SUM(Transition PC) / SUM(Transition Total Plays)` — transition average over scoring + playmaking plays | Phase 4 |
| lg_tr_tov_rate | `= SUM(Transition TOV Total) / SUM(Transition Total Plays)` | Phase 4 |
| TR_AVG_PPP | `= SUM(Transition PTS) / SUM(Transition Poss)` — per possession; used only in TR_PPP_RATIO | Phase 2 |
| TR_OVERALL_TOV_RATE | `= SUM(Transition TOV Total) / SUM(Transition Poss)` (not used in rPC) | Phase 2 |
| TR_AVG_PLAYS | `= mean(100 * Transition Scoring Plays / Possessions Played)` (not used in rPC) | Phase 2 |
| TR_PPP_RATIO | `= TR_AVG_PPP / CTG_HC_PPP` — transition playmaking quality as a multiple of half-court quality | Phase 2 |
| OB_EQUAL_SHARE (E) | `= 75 * SUM(on-ball plays) / SUM(Possessions)` over players with possessions — on-ball plays per 75 for each player on the court | Phase 5 |
| PCT_AST_PTS_IN_PA | See docs/pct_ast_pts_in_pa_spec.md | Computed after: staging + tracking shots ingest |

---

## Raw Data Sources

### Per Game general
**Source:** stats.nba.com
**Key columns:** Player, Team, GP, Min
**Provides:** Team, Games, Minutes

### General PBP
**Source:** PBPStats
**Key columns:** Player, OffPoss
**Provides:** Possessions

### Turnovers PBP
**Source:** PBPStats
**Key columns:** Player, Turnovers, LiveBallTurnovers, DeadBallTurnovers, BadPassTurnovers, BadPassOutOfBoundsTurnovers
**Computed column:** ScoringShareOfTOV = `(Turnovers - BadPassTurnovers - BadPassOutOfBoundsTurnovers) / Turnovers`
**Provides:** Playmaking TOVs for Passing (BadPass + BadPassOOB); ScoringShareOfTOV ratio for playtype scoring

### Positions
**Source:** Basketball-Reference play-by-play page (`scripts/ingest/bbref_positions.py`), one request per season
**Key columns:** PLAYER_ID, % of minutes at PG / SG / SF / PF / C, position_index = `1*PG% + 2*SG% + 3*SF% + 4*PF% + 5*C%`
**Provides:** Position index for expected volume (the combined row for traded players). Read from `assets/data/raw/{season}/{type}/bbref_positions.parquet`; build_season fails if the file is missing.

### Shot quality (xFG)
**Source:** NBA.com, from 2025-26 on (`scripts/ingest/nba_shot_quality.py`): per game, the shot log (`stats.nba.com/stats/shotqualityshotlog`) joined on event number to the live play-by-play (`cdn.nba.com/static/json/liveData/playbyplay/`)
**Key columns:** one row per field-goal attempt: shooter, xFG, made, 2pt/3pt, assister (`assist_id`, made shots only), play-by-play shot descriptor
**Provides:** Each passer's shot-quality estimate, the padding target for PPPA, and the passer/shooter split of shot quality. Read from `assets/data/raw/{season}/{type}/nba_shot_quality.parquet`; build_season fails if the file is missing for a season from XFG_FIRST_SEASON on. Each game is cached under `shot_quality_games/` so daily runs fetch only new games.

### BBI stuff
**Source:** bball-index (manual paste)
**Key columns:** Player, Years experience

### Passing raw data
**Source:** PBPStats
**Key columns:** Player, GP, AST, Secondary AST, Potential AST, AST PTS Created, AST Adj

**Bad potential-assist games (ingest).** NBA.com later revised one game's potential assists to impossible values: BOS–MIA on April 1, 2026 (Scheierman 517 on 4 assists, Brown 281, Adebayo 261; passes made are inflated too, but we don't use them). The values NBA.com first published are in `config/potential_ast_corrections.csv`, recovered by differencing the daily staging snapshots in git from before and after the game. `run_ingest.py` fetches each listed game and, where it still shows the bad value, swaps the original back into the season total. No other season has a player above 1.8× the league's potential assists per assist.

### Playtype raw data (11 playtypes)
**Source:** stats.nba.com — one dataset per playtype
**Playtypes:** Isolation, PNRBH, Post-UP, Roll and Pop, Spot-Up, Handoffs, Open Rim, Off-Screen, Putbacks, Misc, Transition
**Shared columns:** Player, Team, GP, Poss, PPP, PTS, FGM, FGA, FG%, eFG%, FT Freq%, TOV Freq%, SF Freq%, And One Freq%, Score Freq%, Percentile

**Team totals and games per team (ingest).** `nba_playtypes.py` also writes `nba_playtypes_team.parquet` (team totals per play type) and `nba_player_team_games.parquet` (each player's games and minutes per team, the date of his first game there, and the team's games), from NBA.com's game log.

**Traded players' missing team stints (staging).** From 2024-25 on, in some play types NBA.com returns only a traded player's first-team row (spot-up and transition; cut, putbacks and misc; roll and pop in 2025-26). A play type counts as one-team when under 20% of traded players with a row have rows for more than one team (29-85% in every play type through 2023-24). If he had under 10 plays for his first team, he has no row at all. For each team he has no row for, `estimate_missing_stints` averages two estimates: (A) his counts per game in the rows NBA.com has × his games for that team, and (B) the team's total minus the players NBA.com lists, less the normal leftover from players under 10 plays (`NORMAL_LEFTOVER`, median of 2016-17 to 2022-23), split among the team's missing players in proportion to A. A player with no row gets B alone, split by his minutes × the league's plays per minute, and only if his first stint was too short to reach 10 plays. Only stints expected to reach 10 plays are estimated. Rates come from his biggest row (league average with no row). Backtest on seasons with complete rows (`playtype_games_check.py --backtest`): a typical stint is off by 27-33%; totals are 0.89-1.01 of the real rows. Each player's share of estimated play-type plays goes to `nba_pt__EST_SHARE` and the season CSV's "Estimated play-type share"; the website marks those players with a dagger.

**Games missing from NBA.com's data (staging).** Since 2025-26 each team has play-type data for 77-80 of its 82 games. A team's coverage is its play-type GP / its games. For each player × play type, `scale_playtypes_to_games` multiplies Poss, PTS, FGM and FGA by his games / his games in the data (games with each team he has a row for × that team's coverage). NBA.com's GP on a player's row counts only games in which he had a play-type possession, so we don't use it. Rates are unchanged. Checked in `scripts/analysis/playtype_games_check.py`.

---

## Computation Phases

### Phase 1: Standard Playtype Scoring

**One function, called 10 times** — once for each non-Transition playtype.

**Inputs per playtype:** Playtype raw data, ScoringShareOfTOV (joined on Player), on-ball averages (OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP), CTG_TOV_PENALTY

**Per-player calculations (dependency order):**

| Name | Formula | Description |
|------|---------|-------------|
| TOV Total | `round(TOV_Freq_Pct / 100 * Poss, 0)` | Total turnovers |
| Scoring TOVs | `round(TOV Total * ScoringShareOfTOV, 0)` | Scoring-attributed turnovers |
| Scoring Plays | `Poss - TOV Total + Scoring TOVs` | Scoring possessions incl. scoring turnovers |

**Per-playtype aggregates (computed after Scoring Plays for all players):**

| Name | Formula |
|------|---------|
| tab_avg_scoring_ppp | `SUM(PTS) / SUM(Scoring Plays)` — average points per scoring play |
| tab_tov_rate | `SUM(Scoring TOVs) / SUM(Scoring Plays)` — scoring turnovers per scoring play |

**Remaining per-player calculations (n = Scoring Plays):**

| Name | Formula | Description |
|------|---------|-------------|
| Expected plays (E) | See "Expected plays" below | Off-ball play types and putbacks only |
| Extra plays | `share * (n - E)` | Off-ball play types and putbacks only: plays above (or, if negative, below) E due to him |
| Baseline points | Off-ball and putbacks: `(n - Extra) * tab_avg_scoring_ppp + Extra * OB_AVG_PPP`. On-ball (ISO, PNRBH, Post-Up, Misc): `n * OB_AVG_PPP`. From XFG_FIRST_SEASON on, plus his shot quality from passers for this play type (Phase 3) | |
| xTOVs | Off-ball and putbacks: `(n - Extra) * tab_tov_rate + Extra * OB_TOV_RATE`. On-ball: `n * OB_TOV_RATE` | Expected turnovers |
| Volume credit | `Extra * (tab_avg_scoring_ppp + CTG_TOV_PENALTY * tab_tov_rate - OB_NET_PPP)` | Off-ball and putbacks only; reported, already inside the baseline |
| Scoring PPP baseline | `Baseline points / n` (`tab_avg_scoring_ppp` when n = 0) | Reported per player |
| TOV penalty | `(Scoring TOVs - xTOVs) * CTG_TOV_PENALTY` | Excess scoring TOVs vs expected, penalized |
| PAB | `PTS + TOV penalty - Baseline points` | Points Above Baseline |

**Off-ball play types and putbacks.** With net values (points per play + CTG_TOV_PENALTY × turnovers per play):

```
rPC = (PTS + CTG_TOV_PENALTY · Scoring TOVs) − [(n − x) · net_avg + x · OB_NET_PPP],   x = s · (n − E)
   = n · (p − net_avg) + s · (net_avg − OB_NET_PPP) · (n − E)
```

p = (PTS + CTG_TOV_PENALTY · Scoring TOVs) / n, net_avg = the play type's net average, s = the play type's share (VOLUME_SHARE), E = expected plays. A player at his expected volume is judged against the play type's average. Each play above E earns `s · (net_avg − OB_NET_PPP)`, since it displaced an on-ball play; each play below costs it, so the baseline rises above the average at low volume. With zero plays, rPC = `−s · (net_avg − OB_NET_PPP) · E`. Because expected plays add up to actual plays across the league, the volume part sums to zero for each play type, and so does rPC.

**Expected plays (E)**, per player and play type (off-ball, putbacks and transition), computed after Phase 3b:

| Step | Formula |
|------|---------|
| Ratio | EXP_VOLUME_COEFS cubic at his position index, floored at EXP_RATIO_FLOOR; 1.0 when he has no position index |
| Used possessions | `FGA + 0.44 * FTA + TOV` (NBA.com box score) |
| Recorded possessions | Sum of Poss over his 11 play-type rows |
| Coverage | `(Recorded / Used) / season median(Recorded / Used)`, capped at 1; median over players with Poss ≥ COVERAGE_MIN_POSS. Expected plays only count possessions the play-type data records (mostly matters for traded players with partial rows). |
| E | `Ratio * Possessions * Coverage`, rescaled per play type so the season's E adds up to its actual plays |

Players covered: everyone with a row in at least one of the seven play types. Transition plays are scoring + playmaking plays (Transition Total Plays).

**Missing rows.** NBA.com drops a player's row for a play type under 10 possessions, so a missing row counts as zero plays and carries the deduction for E (a zero-play row is added). The row is treated as unknown instead, with no expected plays and no deduction, when E ≥ MISSING_MIN_EXPECTED and his unrecorded possessions (Used − Recorded) are at least E: the plays probably happened and NBA.com lost the row (common in 2023-24, and for traded players in later seasons). E is then recomputed without unknown rows so the totals still match.

**Outputs used downstream:** PTS, Scoring Plays, PAB, Scoring TOVs — per player per playtype.

---

### Phase 2: Transition Scoring + Aggregates

First pass of Transition. Computes scoring columns and aggregates needed by Phase 3. Playmaking columns are deferred to Phase 4.

**Inputs:** Transition raw data, ScoringShareOfTOV, General PBP (Possessions)

**Per-player calculations:**

| Name | Formula | Description |
|------|---------|-------------|
| TOV Total | `round(TOV_Freq_Pct / 100 * Poss, 0)` | Total turnovers |
| Scoring TOVs | `round(TOV Total * ScoringShareOfTOV, 0)` | Scoring-attributed turnovers |
| Transition Playmaking TOVs | `TOV Total - Scoring TOVs` | Turnovers attributed to playmaking |
| Possessions Played | `[from General PBP OffPoss]` | Total offensive possessions |
| Scoring Plays | `Poss - TOV Total + Scoring TOVs` | Scoring possessions incl. scoring turnovers |

**Tab-level aggregates (computed after per-player columns):**

| Name | Formula |
|------|---------|
| TR_AVG_PPP | `SUM(PTS) / SUM(Poss)` — per possession; used only in TR_PPP_RATIO |
| TR_OVERALL_TOV_RATE | `SUM(TOV Total) / SUM(Poss)` (not used in rPC) |
| TR_AVG_PLAYS | `mean(100 * Scoring Plays / Possessions Played)` — per 100 team possessions (not used in rPC) |
| TR_PPP_RATIO | `TR_AVG_PPP / CTG_HC_PPP` |

The transition baseline uses the average over scoring + playmaking plays, computed in Phase 4.

**Outputs used by Phase 3:** Scoring Plays, TOV Total, Transition Playmaking TOVs, plus tab-level aggregates.

---

### Phase 3: Passing & Playmaking

The most complex phase. Computes playmaking value, decomposes into HC vs Transition, computes the on-ball averages, and computes HC Playmaking PAB.

**Inputs:** Passing raw data, Turnovers PBP, Phase 1 Scoring Plays (all 10 playtypes), Phase 2 outputs + aggregates

**Note on split execution:** The on-ball averages need Phase 3b's HC playmaking plays and points, and Phase 1b needs the on-ball averages. See computation order below.

**Shot-quality estimate (from XFG_FIRST_SEASON on; `scripts/calculate/shot_quality.py`).** Padded PPPA pulls a passer's actual PPPA toward his own shot-quality estimate instead of the league average. The estimate is the expected points per attempt of the shots his passes created, from NBA.com's xFG on the shots he assisted:

```
estimate = (points on his assisted makes + m * v) / (SUM over those makes of 1 / max(xFG, XFG_FLOOR) + m * v / x)
```

- Each assisted make with xFG q stands in for 1/q attempts of that quality, so the sum estimates all the attempts his passes led to, misses included, and teammates' shooting luck mostly cancels out. Points count 2 or 3 per make.
- Makes whose play-by-play descriptor contains one of XFG_DRIBBLE_WORDS are left out, to match the one-dribble rule for potential assists.
- m = XFG_PRIOR_MAKES extra makes at the league's shot quality (x = league points ÷ league SUM of 1/xFG, v = league points per assisted make). A passer with no assisted makes gets x.
- The points on his assisted makes leave out his shooters' part of their shot quality (passer/shooter split, below).
- PPPA target rescales the estimate to PPPA units (league average = LG_AVG_PPPA), which absorbs free-throw assists, and-ones and the one-dribble share.
- Settings and XFG_PADDING_VOLUME were chosen in `scripts/analysis/xfg_prior_test.py`: the least padding whose year-over-year RMSE is within 0.3% of the best, the same rule used for PADDING_VOLUME.

**Passer/shooter split of shot quality (from XFG_FIRST_SEASON on; `scripts/calculate/passer_shooter_split.py`).** The quality of a shot set up by a pass comes partly from the passer and partly from the shooter (where he stands, how he moves, how he finishes). We split it so each gets credit only for his part:

- **Shots:** assisted makes that can follow a pass within one dribble: catch-and-shoot threes, catch-and-shoot twos (jump shots from SQ_CLOSE_FT feet out) and shots inside SQ_CLOSE_FT feet. Shots after a dribble move (XFG_DRIBBLE_WORDS) and putbacks (SQ_PUTBACK_WORDS) are left out.
- **Weights:** each make stands for w = 1 / max(xFG, XFG_FLOOR) attempts, as in the shot-quality estimate.
- **Quality:** y = expected points of the shot (2 or 3 × xFG) − the league average for its kind (SUM points ÷ SUM w).
- **Split:** weighted ridge regression, y = passer part + shooter part, with each player once as passer and once as shooter and the equivalent of XFG_PRIOR_MAKES makes at the league average for every player. Each part is then centred within each kind so both net to zero across the league. In 2025-26 about 90% of the variation is the shooter's (`docs/shot_quality_split_results.md`).
- **Shot quality from passers** (by shooter): SUM over his makes of w × passer part, in points, split into catch-and-shoot and close shots. Added to his scoring baseline (Phases 1b and 4).
- **Shooters' part** (by passer): SUM over his assisted makes of w × shooter part. Taken out of the points in his shot-quality estimate.
- **Spreading across play types.** A shooter's catch-and-shoot and close points go to his play types in proportion to his FGM in each × the share of that play type's makes in that kind of shot × the share of those that are assisted, from the table in `docs/pct_ast_pts_in_pa_spec.md` (transition's catch-and-shoot share from `pct_ast_pts_in_pa.json`). A player with no FGM in those play types gets the league's proportions among the play types where he has a row; a player with no row in any of them gets no change.

**Calculations (dependency order):**

| Name | Formula | Description | Phase |
|------|---------|-------------|-------|
| Playmaking TOVs | `TurnoversPBP BadPass + BadPassOOB` | Lookup from Turnovers PBP | 3a |
| Transition scoring plays | `[from Phase 2 Scoring Plays]` | Lookup | 3a |
| Transition TOV Total | `[from Phase 2 TOV Total]` | Lookup | 3a |
| Transition Playmaking TOVs | `[from Phase 2]` | Lookup | 3a |
| HC Playmaking TOVs | `Playmaking TOVs - Transition Playmaking TOVs` | Half-court playmaking turnovers | 3a |
| FT assist | `AST_Adj - AST - Secondary_AST` | Free-throw assists | 3a |
| Playmaking Plays ex TOV | `Potential_AST + FT assist * PCT_FT_AST_NO_SHOT` | Playmaking plays excluding turnovers | 3a |
| Playmaking Pts | `AST_PTS_Created * PCT_AST_PTS_IN_PA + FT assist * LG_AVG_PP_FT_AST` | Total playmaking points (PCT_AST_PTS_IN_PA corrects for assists on 2+ dribble shots which are excluded from Potential AST) | 3a |
| Actual PPPA | `Playmaking Pts / Playmaking Plays ex TOV` | Actual points per playmaking action | 3a |
| PPPA target | Before XFG_FIRST_SEASON: `LG_AVG_PPPA`. From XFG_FIRST_SEASON on: the passer's shot-quality estimate (below), rescaled so `SUM(PPPA target * Playmaking Plays ex TOV) / SUM(Playmaking Plays ex TOV) = LG_AVG_PPPA` | What actual PPPA is pulled toward | 3a |
| PPPA (padded) | `(PPPA target * K + Playmaking Pts) / (Playmaking Plays ex TOV + K)`, K = PADDING_VOLUME before XFG_FIRST_SEASON, XFG_PADDING_VOLUME from it on | Stabilized PPPA estimate | 3a |
| OBS plays | `SUM(Scoring Plays from ISO + PNRBH + Post-UP)` | On-ball scoring plays | 3a |
| HC scoring plays | `OBS plays + Spot-Up + Handoffs + Open Rim + Off-Screen + Putbacks + Misc Scoring Plays` | All half-court scoring plays | 3a |
| Total Scoring Plays | `HC scoring plays + Transition scoring plays` | | 3a |
| Total playmaking plays | `Playmaking Plays ex TOV + Playmaking TOVs` | | 3a |
| HC scoring % | `HC scoring plays / Total Scoring Plays` (default to league avg if ÷0) | | 3a |
| HC% (clamped) | `MAX(MIN(HC scoring %, HC_CLAMP_MAX), HC_CLAMP_MIN)` | | 3a |
| est HC playmaking plays | `HC_REG_INTERCEPT + Total playmaking plays * HC_REG_PLAYMAKING + OBS plays * HC_REG_OBS + HC% * HC_REG_HCPCT` | Regression estimate | 3a |
| est Transition playmaking plays | `TR_REG_INTERCEPT + Transition scoring plays * TR_REG_TRANSITION + Total playmaking plays * TR_REG_PLAYMAKING + HC% * TR_REG_HCPCT` | Regression estimate | 3a |
| est HC playmaking plays (clamped) | `min(max(est HC playmaking plays, 0), Total playmaking plays)` | Clamped to [0, total] | 3a |
| est Transition playmaking plays (clamped) | `min(max(est Transition playmaking plays, 0), Total playmaking plays)` | Clamped to [0, total] | 3a |
| est HC playmaking plays (final) | `if Total playmaking plays = 0 then 0 else est HC (clamped) * (Total playmaking plays / (est HC (clamped) + est Transition (clamped)))` | Normalized so HC + Transition = total | 3b |
| est Transition playmaking plays (final) | `if Total playmaking plays = 0 then 0 else est Transition (clamped) * (Total playmaking plays / (est HC (clamped) + est Transition (clamped)))` | Normalized | 3b |
| Est. Actual HC PPPA | `Playmaking Pts / (est Transition playmaking plays (final) * TR_PPP_RATIO + est HC playmaking plays (final))` | Actual HC points per playmaking action | 3b |
| Est. Actual TR PPPA | `Est. Actual HC PPPA * TR_PPP_RATIO` | Actual Transition points per playmaking action | 3b |
| Est. Transition playmaking points | `est Transition playmaking plays (final) * Est. Actual TR PPPA` | | 3b |
| Est. HC playmaking points | `est HC playmaking plays (final) * Est. Actual HC PPPA` | | 3b |
| HC padded PPPA | `(PPPA (padded) * Playmaking Plays ex TOV) / (est Transition playmaking plays (final) * TR_PPP_RATIO + est HC playmaking plays (final))` | Stabilized HC points per playmaking play. The denominator includes turnovers, so turnovers count as plays worth nothing | 3b |
| TR padded PPPA | `HC padded PPPA * TR_PPP_RATIO` | Stabilized Transition PPPA | 3b |
| ↓ | **OB_AVG_PPP, OB_TOV_RATE and OB_NET_PPP computed here (Computed parameters)** | | |
| xTOV | `est HC playmaking plays (final) * OB_TOV_RATE` | Expected turnovers | 3b |
| HC Playmaking PAB | `HC padded PPPA * est HC playmaking plays (final) + CTG_TOV_PENALTY * HC Playmaking TOVs - est HC playmaking plays (final) * OB_AVG_PPP - CTG_TOV_PENALTY * xTOV` | HC playmaking points above the on-ball average. Each bad-pass turnover costs the baseline play it replaced plus the turnover penalty | 3b |
| HC Playmaking PAB/G | `HC Playmaking PAB / GP` | | 3b |

**Outputs used downstream:** Playmaking Plays ex TOV, Total playmaking plays, est HC playmaking plays (final), est Transition playmaking plays (final), Est. Transition playmaking points, Est. HC playmaking points, HC Playmaking PAB, HC Playmaking PAB/G, OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP.

---

### Phase 4: Transition Playmaking

Second pass of Transition. Adds playmaking columns and computes relative relative points created with scoring/playmaking decomposition.

**Inputs:** Phase 2 per-player columns, Phase 3 outputs, on-ball averages, CTG_TOV_PENALTY

**Note on column context:** All columns below belong to the Transition player DataFrame. Names like "Playmaking Plays" here refer to Transition-specific values, not the Passing tab values from Phase 3.

**Per-player calculations (dependency order):**

| Name | Formula | Description |
|------|---------|-------------|
| Playmaking Plays | `[from Phase 3: est Transition playmaking plays (final)]` | |
| Playmaking Points | `[from Phase 3: Est. Transition playmaking points]` | |
| Playmaking TOVs | `TOV Total - Scoring TOVs` | Transition playmaking turnovers |
| Transition PC | `Playmaking Points + PTS` | Total points created |
| Transition Total Plays | `Scoring Plays + Playmaking Plays` | All transition plays |
| Transition Poss/100 | `100 * Transition Total Plays / Possessions Played` | |
| TOV penalty | `TOV Total * CTG_TOV_PENALTY` | |
| PC w/ TOV penalty | `Transition PC + TOV penalty` | |
| ↓ | **lg_tr_avg_ppp and lg_tr_tov_rate computed here, over players with an NBA.com transition row** | |
| Expected plays (E) | See Phase 1, "Expected plays" | On Transition Total Plays |
| Extra plays | `0.80 * (Transition Total Plays - E)` | Share from VOLUME_SHARE |
| PC baseline | `(Total Plays - Extra) * lg_tr_avg_ppp + Extra * OB_AVG_PPP` | Expected points at baseline |
| xTOV | `(Total Plays - Extra) * lg_tr_tov_rate + Extra * OB_TOV_RATE` | Expected total TOVs |
| Volume credit | `Extra * (lg_tr_avg_ppp + CTG_TOV_PENALTY * lg_tr_tov_rate - OB_NET_PPP)` | Reported; already inside the baseline |
| Baseline PPP | `PC baseline / Transition Total Plays` (`lg_tr_avg_ppp` when there are no plays) | Same formula as the off-ball play types |
| baseline xTOV penalty | `xTOV * CTG_TOV_PENALTY` | |
| PC baseline w/ xTOV | `PC baseline + baseline xTOV penalty + shot quality from passers` (the last from XFG_FIRST_SEASON on, Phase 3) | |
| Relative relative points created | `PC w/ TOV penalty - PC baseline w/ xTOV` | Value added |
| rPC/g | `Relative relative points created / GP` | Checksum input |

**Scoring / Playmaking decomposition:**

| Name | Formula | Description |
|------|---------|-------------|
| Scoring PC w/ TOV penalty | `PTS + CTG_TOV_PENALTY * Scoring TOVs` | |
| xPlaymaking TOVs | `xTOV * Playmaking Plays / Total Plays` | Expected TOVs split by plays, like PC baseline |
| xScoring TOVs | `xTOV - xPlaymaking TOVs` | |
| Scoring PC baseline w/ xTOV | `PC baseline * Scoring Plays / Total Plays + CTG_TOV_PENALTY * xScoring TOVs + shot quality from passers` | All of PC baseline when Total Plays = 0 |
| Scoring relative points created | `Scoring PC w/ TOV penalty - Scoring PC baseline w/ xTOV` | → Final output |
| Scoring rPC/g | `Scoring relative points created / GP` | Checksum input |
| Playmaking PC w/ TOV penalty | `Playmaking Points + CTG_TOV_PENALTY * Playmaking TOVs` | |
| Playmaking PC baseline w/ xTOV | `PC baseline * Playmaking Plays / Total Plays + CTG_TOV_PENALTY * xPlaymaking TOVs` | |
| Playmaking relative points created | `Playmaking PC w/ TOV penalty - Playmaking PC baseline w/ xTOV` | → Final output |
| Playmaking rPC/g | `Playmaking relative points created / GP` | Checksum input |
| Checksum | `Playmaking rPC/g + Scoring rPC/g - rPC/g` | Should be ≈ 0 |

**Outputs used by Phase 6:**

| Phase 4 output | Internal name in Phase 6 | Used for |
|----------------|--------------------------|---------|
| Transition PC | `tr_prf` | Transition PC columns |
| Transition Total Plays | `tr_plays` | Transition Plays columns |
| Scoring relative points created | `tr_sc_pc` | Scoring aggregate (half-court PAB + `tr_sc_pc`) |
| Playmaking relative points created | `tr_pm_pc` | Playmaking aggregate (HC PAB + `tr_pm_pc`) |
| `tr_sc_pc + tr_pm_pc` | `tr_pc` | **Transition rPC columns; also feeds `tot_pc`** |

`tr_pc` is the true total transition rPC (scoring + playmaking), parallel to how `ob_pc` combines on-ball scoring and playmaking.

A player with no Transition row who counts as zero plays (see Phase 1, "Missing rows") gets a zero-play row: no scoring or playmaking plays, and rPC = `−0.80 · (lg_tr_avg_ppp + CTG_TOV_PENALTY · lg_tr_tov_rate − OB_NET_PPP) · E`, all in the scoring part.

---

### Phase 5: On-ball volume part

Every on-ball play starts at the on-ball average (OB_NET_PPP). The volume part credits a player for the plays he took from his teammates' weakest options, and charges him for the plays the team gave to others when he took fewer than his share. Code: `scripts/calculate/onball_volume.py`, called from Phase 6.

**Inputs:** Phase 1 on-ball Scoring Plays (ISO + PNRBH + Post-UP + Misc), Phase 3 est HC playmaking plays (final), General PBP (Possessions)

```python
on_ball_plays = SUM(ISO + PNRBH + PostUp + Misc Scoring Plays) + est HC playmaking plays (final)   # per player
n   = 75 * on_ball_plays / Possessions                     # his on-ball plays per 75, capped at T
E   = 75 * SUM(on_ball_plays) / SUM(Possessions)           # equal share, players with possessions
T   = 5 * E                                                # a team's on-ball load per 75
E'  = E + (1 - OB_VOLUME_SHARE) * (n - E)                  # his expected plays
v(q) = poly(OB_VOLUME_CURVE)(q)                            # value of the k-th play vs the on-ball average, q = k / T
V   = antiderivative of v
volume_part_per_75 = -T * (V(n / T) - V(E' / T)) + c       # positive above E, negative below
volume_part_total  = volume_part_per_75 * Possessions / 75
```

`c` is the same amount per 75 possessions for every player, set each season so the volume part nets to zero across the league. The curve rises, so each extra play earns less credit than each missing play costs, and without `c` the total would be negative even though extra and missing plays balance (about +0.06 to +0.09 per 75).

**Who gets one:** every player with possessions who appears in at least one category. A missing NBA.com on-ball row counts as zero plays (NBA.com drops rows under 10 possessions), so a player with no on-ball scoring row or passing plays still gets the charge for missing plays. As for off-ball, the missing on-ball rows are treated as unknown instead (no volume part) when his expected on-ball scoring plays (the equal share of on-ball scoring plays × Possessions ÷ 75) are at least MISSING_MIN_EXPECTED and his unrecorded possessions are at least that many. Players without pbpstats possessions get no volume part.

**Split:** between on-ball scoring and on-ball playmaking by his share of on-ball plays (scoring plays ÷ on-ball plays; the league share when he has none).

**Outputs used by Phase 6:** `volume_part_total`, its scoring and playmaking parts.

---

### Phase 6: Assemble Final Output

Joins all phase outputs into the season CSV. Everything becomes DataFrame joins on Player.

**Player identity & basics:**

| Column | Source |
|--------|--------|
| Player | Master player list |
| Year | Season string (e.g., "2025-26") |
| Season type | "RS" |
| Tm | Per Game general → Team |
| Games | Per Game general → GP |
| Minutes | Per Game general → Min |
| Possessions | General PBP → OffPoss |
| Years experience | BBI stuff |

**Has data? flags** (boolean, from checking player existence in each source). Individual play-type flags (ISO, Spot-Up, …) are true only for a real NBA.com row. Off-ball categories and Transition also count zero-play rows, so a player with a missing row shows the category with zero plays and the volume deduction.

| Flag | True if player exists in… |
|------|---------------------------|
| On-ball | any of ISO, PNRBH, Post-UP, Misc, or half-court passing plays > 0, or an on-ball volume part (Phase 5) |
| Off-ball: Partner | any of Roll&Pop, Handoffs (including zero-play rows) |
| Off-ball: Space | any of Spot-Up, Off-Screen (including zero-play rows) |
| Off-ball: Crash | any of Open Rim, Putbacks (including zero-play rows) |
| Transition | Transition (including zero-play rows) |
| Passing | half-court or transition passing plays > 0 |
| Any category | OR of all above |
| All | AND of all above |

**Category groupings** (each gets PC, Plays, rORTG, rPC in /g, /36, /75):

| Category | Source playtypes | PC = | Plays = | rPC = |
|----------|-----------------|-------|---------|------|
| On-ball | ISO + PNRBH + Post-UP + Misc + HC Playmaking | SUM(PTS) + Est. HC playmaking points | SUM(Scoring Plays) + est HC playmaking plays (final) | SUM(PAB) + HC Playmaking PAB + volume part |
| Off-ball: Partner | Roll&Pop + Handoffs | SUM(PTS) | SUM(Scoring Plays) | SUM(PAB) |
| Off-ball: Space | Spot-Up + Off-Screen | SUM(PTS) | SUM(Scoring Plays) | SUM(PAB) |
| Off-ball: Crash | Open Rim + Putbacks | SUM(PTS) | SUM(Scoring Plays) | SUM(PAB) |
| Transition | Transition (Phase 4) | Transition PC | Transition Total Plays | `tr_pc` = Scoring relative points created + Playmaking relative points created |

**Aggregates:**

| Aggregate | Definition |
|-----------|------------|
| Total | On-ball + Partner + Space + Crash + Transition |
| Half court | On-ball + Partner + Space + Crash |
| Off-ball | Partner + Space + Crash |
| Scoring | All 11 playtypes: PTS / Scoring Plays / PAB (standard) or **Scoring relative points created only** (`tr_sc_pc`) for Transition; rPC also includes the scoring part of the volume part |
| Playmaking | PC = Est. HC + Est. Transition playmaking points, Plays = Total playmaking plays, rPC = HC Playmaking PAB + **Transition Playmaking relative points created** (`tr_pm_pc`) + the playmaking part of the volume part |
| % Playmaking | Playmaking Plays / Total Plays |

**Identity (holds exactly):**

```
Scoring rPC + Playmaking rPC = Total rPC
```

Scoring and Playmaking together cover all five category PCs (On-ball + Partner + Space + Crash + Transition), and the volume part is split between them:
- Scoring rPC = SUM(10 HC scoring PABs) + `tr_sc_pc` + scoring part of the volume part
- Playmaking rPC = `hc_playmaking_pab` + `tr_pm_pc` + playmaking part of the volume part

**Creation usage metrics:**

| Column | Formula |
|--------|---------|
| Total creation usage | `(Total Plays/g * Games) / Possessions` |
| On-ball creation usage | `(On-ball Plays/g * Games) / Possessions` |
| Off-ball creation usage | `(Off-ball Plays/g * Games) / Possessions` |
| Transition creation usage | `(Transition Plays/g * Games) / Possessions` |
| On-ball share | `On-ball Plays/36 / ((36/48) * 90)` |

**On-ball scoring vs playmaking decomposition:**

| Column | Source |
|--------|--------|
| On-ball Scoring rPC | SUM(PAB from ISO, PNRBH, Post-UP, Misc) + scoring part of the volume part |
| On-ball Playmaking rPC | From Phase 3 (half-court portion) + playmaking part of the volume part |

**The /g, /36, /75, rORTG pattern** — applied to every metric group:

```python
per_game = raw_total / games
per_36   = (per_game * games) / (minutes / 36)
per_75   = (per_game * games) / (possessions / 75)
rORTG    = 100 * pc_total / plays_total
```

All gated by the corresponding "Has data?" flag — null if no data for that category. Playmaking (half-court plus transition passing) is gated on On-ball OR Transition.

---

## Computation Order

The on-ball averages create a cross-phase dependency: they need Phase 1 Scoring PTS/TOVs/Plays AND Phase 3's HC playmaking plays and points. But Phase 1's baselines need the on-ball averages. The solution is to split Phases 1 and 3:

```
 0.  bbref_positions.py — Basketball-Reference positions (raw ingest)
    nba_shot_quality.py — NBA.com per-shot xFG with assisters (raw ingest; seasons from XFG_FIRST_SEASON on)
    compute_pct_ast_pts.py — compute PCT_AST_PTS_IN_PA (runs after staging validation, before build_season.py)
 1.  Load raw data
 2.  Phase 1a:  Standard playtype scoring — partial
               (TOV Total, Scoring TOVs, Scoring Plays only; no xTOVs or PAB yet)
 3.  Phase 2:   Transition scoring + tab-level aggregates
 4.  Phase 3a:  Passing — through clamped regression + HC Playmaking TOVs + padded PPPA
               (from XFG_FIRST_SEASON on, after the passer/shooter split of shot quality)
 5.  Phase 3b:  Passing — normalized regression, PPPA estimates, point estimates
 6.  Compute OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP
 7.  HC Playmaking PAB (against the on-ball average)
 8.  Expected plays for the off-ball play types, putbacks and transition (needs Phase 3b's transition playmaking plays)
 9.  Phase 1b:  Standard playtype scoring — completion (xTOVs, TOV penalty, baselines, PAB; zero-play rows for missing off-ball rows;
               shot quality from passers spread across play types, from XFG_FIRST_SEASON on)
10.  Phase 4:   Transition playmaking (volume-credit baseline; zero-play rows for missing transition rows)
11.  Phase 5:   On-ball volume part (inside Phase 6)
12.  Phase 6:   Assemble final output
```

## Validation

Compare Python output to a known-good Google Sheets export for the same season:

- Phase 1: PAB per playtype per player
- Phase 3: HC Playmaking PAB per player
- Phase 4: Transition Relative relative points created, and Checksum ≈ 0 for all players
- Phase 6: Final CSV row/column counts and spot-check values against existing season file
