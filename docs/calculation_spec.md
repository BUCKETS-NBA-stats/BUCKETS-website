# BUCKETS Calculation Spec

**Purpose:** Blueprint for the Python pipeline that transforms raw NBA data into the season CSV for the BUCKETS website.
**Last updated:** December 2026
**Scope:** All calculations are per-season. League averages and sums refer to one season. Regular season only for now; playoffs later.

---

## What the baselines measure

Every possession is judged against what it would otherwise have been worth. That covers two questions:

- **Situation difficulty.** What would a typical team score in this kind of possession? For off-ball play types, putbacks and transition, we use the play type's league average. For on-ball plays (ISO, PNRBH, Post-Up, Misc and half-court playmaking), which are interchangeable ways of attacking a set defense, we use one league average across all on-ball plays.
- **Opportunity cost.** If this player hadn't used the possession, what would his team have done with it instead? On-ball plays answer this with the on-ball volume part (Phase 5): a player who takes more on-ball plays than a random player pushes out his teammates' weakest options, and one who takes fewer leaves plays for the team's best remaining options. Off-ball play types, putbacks and transition answer it with the volume credit (Phases 1 and 4): plays beyond the volume expected for a player's position are partly his own doing, and his share of them is valued against the on-ball average (the on-ball play each one displaced) instead of the play type's average.

All averages and turnover rates are per scoring or playmaking play: a player's bad-pass turnovers count as playmaking plays (his own split, from the play-by-play), the rest as scoring plays. Points and baselines are compared after the turnover penalty, so each category nets to zero across the league. The on-ball volume part is centred so it also nets to zero. Padded passing is compared with the league's padded passing (padding adjustment, Phases 3 and 4), so it nets to zero too.

---

## Constants & Parameters

All tunable values in one place. In Python, these live in a config dict.

### League-wide averages (from the play-by-play)

Season-specific values counted from the saved play-by-play by scripts/ingest/nba_pbp_league_averages.py (pbp_league_averages.json), with Cleaning the Glass's definitions: plays split at offensive rebounds, garbage time and likely heaves left out; transition = first attempt within 7 seconds of the steal, the missed shot the defence rebounded or the basket; putback = first attempt within 6 seconds of the missed shot after a player's offensive rebound; half court = every other play. The numbers below are 2025-26's.

| Name | Value | Description |
|------|-------|-------------|
| LG_HC_PPP | 0.989 | League half-court points per play. Used only in TR_PPP_RATIO, to estimate transition playmaking quality |
| LG_HC_OREB_PCT | 0.290 | League offensive rebound rate on half-court missed field goals |
| LG_PUTBACK_PPP | 1.132 | League putback points per play |
| TOV_PENALTY | `= -LG_HC_OREB_PCT * LG_PUTBACK_PPP` → ≈ -0.329 | Expected lost points per turnover (missed Oreb opportunity) |

### Passing & playmaking parameters

| Name | Value | Description |
|------|-------|-------------|
| FT_AST_PLAYS_FIRST_SEASON | 2024-25 | First season whose potential assists leave out passes followed by a shooting foul on a missed shot; from here on FT assists are added as passing plays |
| AND1_IN_AST_PTS_LAST_SEASON | 2024-25 | Last season whose AST PTS Created include the made and-one free throw |
| PTS_PER_FT_TRIP | per season, play-by-play (1.53–1.61) | League points per shooting-foul trip after a missed shot (2- and 3-shot trips): `nba_pbp_ft_values.json`, default 1.58 |
| PTS_PER_AND1_FT | per season, play-by-play (0.71–0.76) | League points per and-one free throw: `nba_pbp_ft_values.json`, default 0.74 |
| PCT_AST_PTS_IN_PA | computed per season | Fraction of AST PTS Created from ≤1 dribble shots (computed per season from tracking shot data), then restated over made-shot points (free throws in passing, below) |
| LG_AVG_PPPA | `= SUM(Playmaking Pts) / SUM(Playmaking Plays ex TOV)` | League average points per playmaking action (computed from data) |
| PADDING_VOLUME | 800 | Pseudo-observations for padded PPPA (seasons before XFG_FIRST_SEASON). Chosen by the padding rule: predict each passer's next season, 2013-14 to 2024-25; among paddings within one standard error of the best (resampling players), the lightest |
| POTENTIAL_AST_EARLY | (2016-17, 0.92) | NBA.com's potential assists are multiplied by 0.92 up to 2016-17 (SportVU cameras) |
| POTENTIAL_AST_LATE | (2024-25, 0.94) | ... and by 0.94 from 2024-25 on, so each camera era's potential assists per shot after a catch play (Synergy) match 2017-18 to 2023-24 |
| FT_AST_CREDIT_SCALE | 2017-18: 2.00, 2018-19: 2.07 | NBA.com recorded about half the usual free-throw assists in these seasons (regular season and playoffs). His free-throw assist credit uses his count times this, so the league's free-throw assists per foul trip after a missed shot match 2016-17 and 2019-20 |
| XFG_FIRST_SEASON | 2025-26 | First season with NBA.com per-shot xFG; from here on padded PPPA uses the shot-quality target |
| XFG_PADDING_VOLUME | 600 | Pseudo-observations for padded PPPA, shot-quality target |
| XFG_FLOOR_PCTL | 0.05 | xFG floor by kind of shot: the point only this share of the season's shots of that kind (without a dribble word) fall below. An assisted make's xFG below its kind's floor counts as the floor |
| XFG_FLOOR_EDGES_FT | 3, 10, 16 | Kinds of shot for the floor: threes, and twos split at these distances |
| XFG_PRIOR_MAKES | 50 | Extra assisted makes at the league's shot quality in the shot-quality estimate |
| DRIBBLE_WORDS | pullup, stepback, driving, fadeaway, turnaround, floating | Words in a play-by-play shot description that mark a shot after a dribble move, matched with spaces and hyphens removed. Used by the shot-quality estimate, the passer/shooter split and each passer's share of assisted points within one dribble |
| PASSER_DRIBBLE_PADDING | 500 | Assisted points of padding toward his predicted share in each passer's measured share of assisted points within one dribble |
| PASSER_DRIBBLE_FIRST_SEASON | 2015-16 | First season that uses passers' measured shares of assisted points within one dribble; earlier seasons use his predicted share |
| SQ_CLOSE_FT | 10 | Passer/shooter split: shots inside this distance are one kind of shot; farther jump shots are catch-and-shoot (twos and threes apart) |
| SQ_PUTBACK_WORDS | tip, putback | Passer/shooter split: descriptors left out (putbacks) |
| CN_PPP_RATIO_DEFAULT | 0.968 | Connective passing quality relative to on-ball passing in seasons without Synergy: the average of each Synergy season's ratio (0.957–0.982, 2013-14 to 2023-24) |

### Passing split (on-ball, connective, transition)

`scripts/calculate/passing_split.py`; prediction coefficients and stretch factors in `config/passing_split_model.json` from `scripts/analysis/fit_passing_split.py`.

| Name | Value | Used in |
|------|-------|---------|
| ONBALL_SHOT_TO_PA | 0.883 | Synergy's shots after his passes out of isolation, pick-and-roll and post-ups count every shot; potential assists only those within one dribble (the chance count's on-ball factor, config/early_passing_model.json) |
| Split basis | completed passes | Shares are of his completed passes; fouled passes split like shots after passes. Bad passes are added after: transition from NBA.com; half court split on-ball / connective by his play-type turnovers less their non-pass share (`build_season.bad_pass_evidence`; isolation, pick-and-roll and post-up over his half-court play types other than Misc), padded toward his expected share |
| BAD_PASS_SPLIT_PADDING | 25 | His play-type bad-pass evidence padded toward his expected on-ball share: completed on-ball passes × q ÷ (that + completed connective passes), q = the league's on-ball over connective bad passes per completed pass (2.4–5.7 by season), set so the league's expected share matches its evidence. Lightest padding within one standard error of the best (35) at predicting next season's split, 2005-06 to 2025-26 |
| SYNERGY_LAST_SEASON | 2023-24 | Last season with Synergy's counts (to March 20, 2024) |
| Stretch | on-ball 1.35, transition 1.40, connective 1.34 | Predicted shares of completed passes stretched around the league share on the log-odds scale so their spread matches the real split (fitted on 2020-21 to 2022-23, players with 300+ completed passes) |
| Floor | 0.07 | Each raw predicted share held within [0.07, 0.93] before the log-odds stretch: the lightest floor within one standard error of the best held-out share miss |

### On-ball volume part

| Name | Value | Description |
|------|-------|-------------|
| OB_VOLUME_CURVE | (0.5594, −0.7996, 0.5781, −0.1986) | Value of a team's k-th on-ball play per 75 vs the on-ball average, from least to most efficient option: cubic in q = k ÷ team load, highest power first. Fitted on 2013-14 to 2025-26 player-seasons with 50+ on-ball plays, luck removed (his gap from the average for his volume over up to three seasons, weighted by plays × 1, 0.7, 0.5), each counted by its possessions (`scripts/analysis/onball_volume_analysis.py`) |
| OB_VOLUME_SHARE | 0.91 | Share of his extra or missing on-ball plays due to him (players who change teams vs players who stay, same script). Curve and share refitted when connective passing left on-ball plays |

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
| Connective passing | 0.75 (uncertainty 0.17; covariance ratio, `scripts/analysis/fit_connective_volume.py`) |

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
| Connective passing | 1.15 | 0.86 | 0.85 | 1.01 | 1.20 |

| Name | Value | Description |
|------|-------|-------------|
| EXP_RATIO_FLOOR | 0.05 | Lowest expected volume, as a multiple of the league rate |
| POSITION_MIN_POSS | 600 | Players with this many possessions and no position index are reported |

### Computed parameters (derived during pipeline execution)

These depend on the data and are computed at specific points in the pipeline. Listed here for reference; see the computation order for when each becomes available.

| Name | Formula | Computed after |
|------|---------|----------------|
| OB_AVG_PPP | `= (SUM(ISO + PNRBH + Post-Up + Misc PTS) + SUM(Est. on-ball passing points)) / (SUM(ISO + PNRBH + Post-Up + Misc Scoring Plays) + SUM(est on-ball passing plays))` — on-ball average | Phase 3b |
| OB_TOV_RATE | `= (SUM(ISO + PNRBH + Post-Up + Misc Scoring TOVs) + SUM(on-ball bad passes + receiver turnovers)) / (same plays as OB_AVG_PPP)` | Phase 3b |
| OB_NET_PPP | `= OB_AVG_PPP + TOV_PENALTY * OB_TOV_RATE` — on-ball average after the turnover penalty | Phase 3b |
| lg_tr_avg_ppp | `= SUM(Transition PC) / SUM(Transition Total Plays)` — transition average over scoring + playmaking plays | Phase 4 |
| lg_tr_tov_rate | `= SUM(Transition TOV Total + receiver turnovers) / SUM(Transition Total Plays)` | Phase 4 |
| TR_AVG_PPP | `= SUM(Transition PTS) / SUM(Transition Poss)` — per possession; used only in TR_PPP_RATIO | Phase 2 |
| TR_OVERALL_TOV_RATE | `= SUM(Transition TOV Total) / SUM(Transition Poss)` (not used in rPC) | Phase 2 |
| TR_AVG_PLAYS | `= mean(100 * Transition Scoring Plays / Possessions Played)` (not used in rPC) | Phase 2 |
| TR_PPP_RATIO | `= TR_AVG_PPP / LG_HC_PPP` — transition playmaking quality as a multiple of half-court quality | Phase 2 |
| OB_EQUAL_SHARE (E) | `= 75 * SUM(on-ball plays) / SUM(Possessions)` over players with possessions — on-ball plays per 75 for each player on the court | Phase 5 |
| PCT_AST_PTS_IN_PA | See docs/pct_ast_pts_in_pa_spec.md | Computed after: staging + tracking shots ingest |

---

## Raw Data Sources

### Per Game general
**Source:** stats.nba.com
**Key columns:** Player, Team, GP, Min
**Provides:** Team, Games, Minutes

### Possessions and turnovers (play-by-play)
**Source:** NBA.com play-by-play saved by `scripts/ingest/nba_pbp_shots.py`, split into possessions by `scripts/ingest/nba_pbp_possessions.py` (staged with the prefix `pbp__`)
**Key columns:** PLAYER_ID, OffPoss
**Provides:** Possessions

We follow who is on the floor through each game's substitutions, and end a possession on a made shot (not an and-one), the last free throw of a trip made (technical, flagrant, away-from-play, clear-path and take free throws left out), a defensive rebound, a turnover, or the end of a period when the team had done something with the ball, had a miss waiting for a rebound, or had held it for 12 seconds or more. Each player on the floor for his team's possession gets one. A possession that ends on free throws goes to the five on the floor when the foul was called. Each run checks every player's minutes on the floor in each game against the box score (99.9% within a minute in recent seasons).

### Turnovers (play-by-play)
**Source:** the same play-by-play
**Key columns:** PLAYER_ID, Turnovers, BadPassTurnovers, BadPassOutOfBoundsTurnovers. Bad passes: the live feed's "bad pass" turnovers and out-of-bounds turnovers described as a bad pass; before 2019-20, "Bad Pass", "Out of Bounds - Bad Pass Turnover", and "Lost Ball" turnovers with a steal at the same moment
**Computed column:** ScoringShareOfTOV = `(Turnovers - BadPassTurnovers - BadPassOutOfBoundsTurnovers) / Turnovers`
**Provides:** Playmaking TOVs for Passing (BadPass + BadPassOOB); ScoringShareOfTOV ratio for playtype scoring

### Positions
**Source:** Basketball-Reference play-by-play page (`scripts/ingest/bbref_positions.py`), one request per season
**Key columns:** PLAYER_ID, % of minutes at PG / SG / SF / PF / C, position_index = `1*PG% + 2*SG% + 3*SF% + 4*PF% + 5*C%`
**Provides:** Position index for expected volume (the combined row for traded players). Read from `assets/data/raw/{season}/{type}/bbref_positions.parquet`; build_season fails if the file is missing.

### Shot zones
**Source:** NBA.com play-by-play (`scripts/ingest/nba_pbp_shots.py`: every shot's distance and description) and, through 2019-20, NBA.com's shot chart (`scripts/ingest/nba_shot_chart.py`, `shotchartdetail`: each shot's spot on the floor, one request per team per season)
**Key columns:** per shot: game, event number, shooter, made, three, distance; per player in staging: FGA and FGM from 0-3 ft, 3-10 ft, 10-16 ft, 16 ft to the 3-point line, and 3PT, and his described shots by row of the description table and zone (Phase 6)
**Provides:** Each player's real shot zones, for the "Total" zone columns and the zone split by context (`scripts/stage/shot_distances.py`). Staged as counts: `nba_zone__FGA_{zone}` and `nba_zone__FGM_{zone}`, and `nba_desc__{row}_{zone}_A` and `_M` (described attempts and makes). We measure distance the way Basketball-Reference does, which also takes it from NBA.com:
- Through 2019-20: from the shot chart, joined to the play-by-play on game and event number (99.9% of shots; a shot the chart doesn't have keeps the play-by-play distance). The older play-by-play rounds distance to the nearest foot, so a "3 ft" shot could fall on either side of the 3-foot line. The live play-by-play, which 2019-20 has for most games, measures from a point about half a foot further back than the chart; Basketball-Reference's 2019-20 zones follow the chart, so we use it for every 2019-20 shot.
- From 2020-21 on: the live play-by-play, to a tenth of a foot.

Checked against Basketball-Reference's zone shares for players with 300+ FGA, 2013-14 to 2025-26: off by 0.03 to 0.30 percentage points on average in each zone (threes least, 0-3 ft most), and by at most 1.8 points for any player. NBA.com has a distance for every shot, including the 1-2% Basketball-Reference has none for in 2021-22 and 2022-23. The shot chart takes 30 requests per season and is fetched once; the daily run doesn't need it.

### Shot kinds (tracking)
**Source:** NBA.com `LeagueDashPlayerPtShot` (`scripts/ingest/nba_tracking_shots.py`), one call each for catch-and-shoot, pull-ups and shots inside 10 ft, all seasons
**Key columns:** PLAYER_ID, 2PA, 2PM, 3PA, 3PM for each kind (`cs_`, `pu_`, `lt10_`)
**Provides:** Each player's catch-and-shoot and pull-up twos and threes, for the zone split by context. Written to `nba_tracking_shot_kinds.parquet`, staged with the prefix `nba_trk__`. The three kinds cover about 99% of FGA and 99.7% of 3PA. The same script still writes the league totals used by `compute_pct_ast_pts.py`.

### Shot quality (xFG)
**Source:** NBA.com, from 2025-26 on (`scripts/ingest/nba_shot_quality.py`): per game, the shot log (`stats.nba.com/stats/shotqualityshotlog`) joined on event number to the live play-by-play (`cdn.nba.com/static/json/liveData/playbyplay/`)
**Key columns:** one row per field-goal attempt: shooter, xFG, made, 2pt/3pt, assister (`assist_id`, made shots only), play-by-play shot descriptor
**Provides:** Each passer's shot-quality estimate, the padding target for PPPA, and the passer/shooter split of shot quality. Read from `assets/data/raw/{season}/{type}/nba_shot_quality.parquet`; build_season fails if the file is missing for a season from XFG_FIRST_SEASON on. Each game is cached under `shot_quality_games/` so daily runs fetch only new games.

### BBI stuff
**Source:** bball-index (manual paste)
**Key columns:** Player, Years experience

### Passing raw data
**Source:** stats.nba.com (tracking)
**Key columns:** Player, GP, AST, Secondary AST, Potential AST, AST PTS Created, AST Adj

**Bad potential-assist games (ingest).** NBA.com later revised one game's potential assists to impossible values: BOS–MIA on April 1, 2026 (Scheierman 517 on 4 assists, Brown 281, Adebayo 261; passes made are inflated too, but we don't use them). The values NBA.com first published are in `config/potential_ast_corrections.csv`, recovered by differencing the daily staging snapshots in git from before and after the game. `run_ingest.py` fetches each listed game and, where it still shows the bad value, swaps the original back into the season total. No other season has a player above 1.8× the league's potential assists per assist.

### Playtype raw data (11 playtypes)
**Source:** stats.nba.com — one dataset per playtype
**Playtypes:** Isolation, PNRBH, Post-UP, Roll and Pop, Spot-Up, Handoffs, Open Rim, Off-Screen, Putbacks, Misc, Transition
**Shared columns:** Player, Team, GP, Poss, PPP, PTS, FGM, FGA, FG%, eFG%, FT Freq%, TOV Freq%, SF Freq%, And One Freq%, Score Freq%, Percentile

**Whole counts from NBA.com's rates (staging).** NBA.com gives FGM, FGA and eFG% per play type but not 3PM. Since eFG% = (FGM + 0.5 × 3PM) / FGA, 3PM = 2 × (eFG% × FGA − FGM), rounded to a whole make and kept between 0 and FGM. eFG% has 3 decimals, so this is within one make for almost every row. Turnovers = TOV Freq% × Poss, rounded to a whole turnover. These are the only places we round: both recover a real whole count from a rounded rate. Estimates are kept as decimals.

**Team totals, games and box score per team (ingest).** `nba_playtypes.py` also writes `nba_playtypes_team.parquet` (team totals per play type), `nba_player_team_games.parquet` (each player's games, minutes and box score per team, the date of his first game there, and the team's games, from NBA.com's game log) and `nba_playtypes_last_seen.parquet` (every row NBA.com has listed this season, as last listed).

**Free throws by kind (ingest).** `nba_pbp_shots.py` also writes `nba_pbp_special_ft.parquet`: each player's technical, flagrant, away-from-play, clear-path and transition take-foul free throws per team (attempts, makes, trips), read from the play-by-play. A free throw the feed doesn't label takes the kind of the last non-technical foul before it. Technical free throws are in no play type: in a per-player check (players listed in all 11 play types, 2013-14 to 2024-25) each made technical adds 1.07 points to the gap between box-score and play-type points, against 0.33 for flagrant, 0.37 for away-from-play, 0.69 for clear-path and 0.72 for take-foul free throws, which NBA.com's play types already hold in part. FILL_FT_OUTSIDE (technical) lists the kinds treated as outside the play types.

**Games (ingest).** `nba_pbp_shots.py` also writes `nba_games.parquet`: each game's date and home team, from NBA.com's team game log. The home team's arena is whose scorekeepers describe the shots (each passer's share of assisted points within one dribble, Phase 3a).

**Filling the play types NBA.com doesn't list (staging, `scripts/stage/fill_playtypes.py`).** NBA.com lists a player's play type only when he has 10 or more plays; from 2024-25 on it often lists only a traded player's first team in some play types; and it sometimes drops a row it listed earlier. Staging fills every player × team × play type so that each player's play types add up to his box score with that team:

1. **Games missing from NBA.com's data.** Since 2025-26 each team has play-type data for 77-80 of its 82 games. Each team's play-type totals and its players' listed rows are multiplied by the team's games / its games in the play-type data.
2. **Rows dropped since an earlier day.** A row NBA.com listed earlier this season and doesn't list today keeps its last listed numbers (`nba_playtypes_last_seen.parquet`). For 2025-26 these come from the daily staging copies in git (January 11-14 and March 29 - April 12); earlier seasons have none.
3. **The grid.** For each team, the rows are its players and the columns the 11 play types; the cells are the plays NBA.com doesn't list.
   - Column totals: the team's play-type total minus the rows listed or kept.
   - Row totals: his box score with the team minus his listed or kept rows. Plays aren't in the box score, so his plays are FGA + 0.44 × FTA + TOV. Free throws in no play type (FILL_FT_OUTSIDE) come off his points and free throws first.
   - Each cell starts at his expected plays: rate × his possessions with the team (his play-by-play possessions split by minutes). Rate = (his plays + K × position rate) / (his possessions + K), from his earlier seasons' filled tables and, for a traded player, this season's rows for his other teams. Earlier seasons used (FILL_HISTORY_SEASONS): last season only for ISO, PnR Ball Handler, Roll/Pop, Post-Up, Handoff and Off-Screen; the last three (weights 1, 0.7 and 0.5) for Spot-Up, Cut, Putbacks, Misc and Transition, where three seasons predict better than one by more than 0.3%. Position rate = the FILL_POSITION_COEFS cubic at his position index × the season's league rate (EXP_VOLUME_COEFS for the off-ball play types, putbacks and transition; the on-ball play types fitted the same way). K = FILL_PADDING_POSS, chosen the way PADDING_VOLUME was: predict each player's rate from earlier seasons, RMSE across players with 600+ possessions in both seasons (each counted once), and the least K within 0.3% of the best (`scripts/analysis/fill_expected_rates.py`, `docs/fill_padding_results.md`). A player with no earlier seasons gets the position rate.
   - Minimums from the play-by-play (`nba_pbp_shots.parquet`), in attempts, turned into plays at the team's unlisted attempts per play and never above his attempts: Putbacks ≥ his tip and putback shots; Transition ≥ his shots tagged fast break (2019-20 on) or running (2015-16 on) that aren't putbacks; Cut + Off-Screen + Roll/Pop ≥ his cutting shots (2015-16 on).
   - The cells are scaled to the row and column totals in turn until both match. A cell stays at 10 plays or under (NBA.com lists every player with 10 or more). When the totals can't be met that way, the rest goes to the cells expected furthest above 10 (by expected plays, if none in his row is).
   - FGA, FGM, 3PM, points and turnovers are each their own grid, starting from the filled plays × the team's unlisted rate per play in that play type. In a filled cell, attempts stay at or below plays, points at or below 3 per play, turnovers at or below plays, makes at or below attempts and 3PM at or below makes.
4. **The rest of the box score.** Team play-type totals hold a little less than the box score (about 99.8% of FGA), so each player's remainder in each stat is spread over all his play types in proportion (makes only where there's room under attempts). A cut never takes a row below its minimum from step 5.
5. **Seasons in the old Synergy downloads** (config `FILL_SYNERGY`; `scripts/ingest/synergy_archive.py`; regular season only). Synergy recorded the rows NBA.com leaves out, so we use them instead of estimating:
   - **2013-14 to 2022-23 ("full"):** every row NBA.com doesn't list takes Synergy's plays, points, shots, makes, threes and turnovers (SOURCE synergy). A row neither lists had no plays (SOURCE none). NBA.com's rows plus Synergy's add up to each team's play-type totals (exactly in 2013-14 and 2016-17, within 0.1% in 2022-23), so the grid has nothing left to fill; only step 4 runs. Where both have a row, the source that saw all his games wins: NBA.com's row unless it covers fewer games than he played (box score) and Synergy's covers more (Synergy's count only up to his box-score games). In 2014-15, 2015-16 and 2019-20 to 2022-23, 30-odd NBA.com rows a season cover under 80% of his games (Boban Marjanovic 2019-20: 23 of 44) and fall well short of Synergy's, whose rows add up to his box score.
   - **2023-24 ("to_date"):** the archive runs only to March 20, 2024 (each team's first 67-70 games; `synergy_coverage.parquet` gives each player's minutes in those games). For each row NBA.com doesn't list, Synergy's counts to then are minimums in every stat (FLOOR_POSS), and the cell starts at Synergy's count + rate × his possessions in the games after March 20 (his possessions × his share of minutes after it). The grid then runs as in step 3. In basketball terms: what we saw, plus an estimate for the last month.

Outputs: `staging/{season}__{type}__playtypes.parquet`, one row per player × team × play type with SOURCE listed (NBA.com today), kept, synergy, none or filled, and FLOOR_POSS (step 5); and per player in the staging file, summed over teams, `nba_pt_{slug}__POSS, PTS, FGA, FGM, FG3M, TOV, PPP, TOV_POSS_PCT, LISTED` (a real row: NBA.com's, kept or Synergy's), `nba_ft__OUTSIDE_FTM` (made free throws in no play type), `pbp_ast__PTS`, `pbp_ast__PLAIN_PTS` and `pbp_ast__ADJ_PLAIN_PTS` (his assisted points in the play-by-play: all, on shots without a dribble word, and within one dribble at an average arena) and `nba_pt__EST_SHARE`: his plays given above 10 in the grid / his play-type plays (a traded player's missing stint, or a row NBA.com dropped). The season CSV carries it as "Estimated play-type share"; the website marks players above 10%. Each season's expected rates use only that season and earlier ones, so seasons are built in order.

---

## Computation Phases

### Phase 1: Standard Playtype Scoring

**One function, called 10 times** — once for each non-Transition playtype.

**Inputs per playtype:** Playtype raw data, ScoringShareOfTOV (joined on Player), NONPASS_TOV_SHARE, on-ball averages (OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP), TOV_PENALTY

**Per-player calculations (dependency order):**

| Name | Formula | Description |
|------|---------|-------------|
| TOV Total | Staging `nba_pt_{slug}__TOV` | Total turnovers |
| Scoring TOVs | His half-court non-pass turnovers spread over his play types (below) | Scoring-attributed turnovers |
| Scoring Plays | `Poss - TOV Total + Scoring TOVs` | Scoring possessions incl. scoring turnovers |

**Scoring TOVs by play type.** NBA.com files a play by how the possession started for him, not by what he did with the ball, so its play-type turnovers include bad passes: a bad pass after catching a handoff is a handoff turnover. The play-by-play tells us how many of his turnovers were bad passes, but not in which play types. Every bad pass counts as passing (On-ball in the half court), so the Scoring TOVs of the 10 half-court play types must add up to his half-court non-pass turnovers:

```
total           = ScoringShareOfTOV * SUM(TOV Total over the 10 play types)
Scoring TOVs[t] = total * NONPASS_TOV_SHARE[t] * TOV Total[t] / SUM(NONPASS_TOV_SHARE * TOV Total)
```

- NONPASS_TOV_SHARE (config.py) is the share of each play type's turnovers that are not bad passes. We fitted it on 2013-14 to 2025-26 player-seasons with 40+ turnovers: for each player, his play-type turnovers times these shares should add up as closely as possible to his non-pass turnovers (scaled to his play-type turnovers, since NBA.com's play types hold about 97% of all turnovers). Shares are kept between 0 and 1 (`scripts/analysis/fit_tov_nonpass_share.py`, results in `docs/tov_nonpass_share_results.md`).

| ISO | PNRBH | Post-Up | Misc | Roll and Pop | Handoff | Spot-Up | Off-Screen | Cut | Putbacks |
|---|---|---|---|---|---|---|---|---|---|
| 0.94 | 0.25 | 0.76 | 0.41 | 0.88 | 0.64 | 0.71 | 0.58 | 1.00 | 1.00 |

- These shares predict a player's non-pass share of his play-type turnovers with an error of 0.09, against 0.13 for one league share (0.51) for every play type. Fits on single seasons are noisy for the smaller play types (Handoff, Off-Screen), so we use the pooled fit; 2013-14 to 2018-19 and 2019-20 to 2025-26 agree within 0.05 except Off-Screen (0.53 vs 0.70).
- A play type never gets more Scoring TOVs than its TOV Total; the excess goes to his other play types in the same proportions. They're kept as decimals: this splits an estimate.
- Example, Stephen Curry 2024-25: 200 turnovers, 140 bad passes (ScoringShareOfTOV 0.30). His half-court play types hold 156.0 turnovers, so total = 0.30 × 156.0 = 46.8. With his one share for every play type, On-ball got 27.9 and Off-ball 18.9; by play type it is 20.7 On-ball (ISO 5.7, PNRBH 9.3, Post-Up 0.4, Misc 5.2) and 26.1 Off-ball (Handoff 9.0, Off-Screen 7.8, Spot-Up 3.0, Cut 3.0, Roll and Pop 2.1, Putbacks 1.2).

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
| Volume credit | `Extra * (tab_avg_scoring_ppp + TOV_PENALTY * tab_tov_rate - OB_NET_PPP)` | Off-ball and putbacks only; reported, already inside the baseline |
| Scoring PPP baseline | `Baseline points / n` (`tab_avg_scoring_ppp` when n = 0) | Reported per player |
| TOV penalty | `(Scoring TOVs - xTOVs) * TOV_PENALTY` | Excess scoring TOVs vs expected, penalized |
| PAB | `PTS + TOV penalty - Baseline points` | Points Above Baseline |

**Off-ball play types and putbacks.** With net values (points per play + TOV_PENALTY × turnovers per play):

```
rPC = (PTS + TOV_PENALTY · Scoring TOVs) − [(n − x) · net_avg + x · OB_NET_PPP],   x = s · (n − E)
   = n · (p − net_avg) + s · (net_avg − OB_NET_PPP) · (n − E)
```

p = (PTS + TOV_PENALTY · Scoring TOVs) / n, net_avg = the play type's net average, s = the play type's share (VOLUME_SHARE), E = expected plays. A player at his expected volume is judged against the play type's average. Each play above E earns `s · (net_avg − OB_NET_PPP)`, since it displaced an on-ball play; each play below costs it, so the baseline rises above the average at low volume. With zero plays, rPC = `−s · (net_avg − OB_NET_PPP) · E`. Because expected plays add up to actual plays across the league, the volume part sums to zero for each play type, and so does rPC.

**Expected plays (E)**, per player and play type (off-ball, putbacks and transition), computed after Phase 3b:

| Step | Formula |
|------|---------|
| Ratio | EXP_VOLUME_COEFS cubic at his position index, floored at EXP_RATIO_FLOOR; 1.0 when he has no position index |
| E | `Ratio * Possessions`, rescaled per play type so the season's E adds up to its actual plays |

Players covered: everyone with plays in staging. Every player has every play type (NBA.com's rows, kept or filled: see "Filling the play types NBA.com doesn't list"), so his volume is measured from his estimated plays where NBA.com lists none. Transition plays are scoring + playmaking plays (Transition Total Plays).

**Outputs used downstream:** PTS, Scoring Plays, PAB, Scoring TOVs — per player per playtype.

---

### Phase 2: Transition Scoring + Aggregates

First pass of Transition. Computes scoring columns and aggregates needed by Phase 3. Playmaking columns are deferred to Phase 4.

**Inputs:** Transition raw data, ScoringShareOfTOV, General PBP (Possessions)

**Per-player calculations:**

| Name | Formula | Description |
|------|---------|-------------|
| TOV Total | Staging `nba_pt_transition__TOV` | Total turnovers |
| Scoring TOVs | `TOV Total * ScoringShareOfTOV` | Scoring-attributed turnovers |
| Transition Playmaking TOVs | `TOV Total - Scoring TOVs` | Turnovers attributed to playmaking |
| Possessions Played | `[from General PBP OffPoss]` | Total offensive possessions |
| Scoring Plays | `Poss - TOV Total + Scoring TOVs` | Scoring possessions incl. scoring turnovers |

**Tab-level aggregates (computed after per-player columns):**

| Name | Formula |
|------|---------|
| TR_AVG_PPP | `SUM(PTS) / SUM(Poss)` — per possession; used only in TR_PPP_RATIO |
| TR_OVERALL_TOV_RATE | `SUM(TOV Total) / SUM(Poss)` (not used in rPC) |
| TR_AVG_PLAYS | `mean(100 * Scoring Plays / Possessions Played)` — per 100 team possessions (not used in rPC) |
| TR_PPP_RATIO | `TR_AVG_PPP / LG_HC_PPP` |

The transition baseline uses the average over scoring + playmaking plays, computed in Phase 4.

**Outputs used by Phase 3:** Scoring Plays, TOV Total, Transition Playmaking TOVs, plus tab-level aggregates.

---

### Phase 3: Passing & Playmaking

The most complex phase. Computes playmaking value, splits it three ways (on-ball, connective, transition), computes the on-ball averages, and computes on-ball and connective passing PAB.

**Inputs:** Passing raw data, Turnovers PBP, Phase 1 Scoring Plays (all 10 playtypes), Phase 2 outputs + aggregates

**Note on split execution:** The on-ball averages need Phase 3b's on-ball passing plays and points, and Phase 1b needs the on-ball averages. Connective PAB needs expected plays (position). See computation order below.

**Three kinds of passing play** (`scripts/calculate/passing_split.py`):
- **On-ball:** passes out of his own isolation, pick-and-roll and post-ups. Part of On-ball, judged against the on-ball average.
- **Connective:** every other half-court pass. An off-ball play type (Off-ball: Connect): its own league average, and volume credit for plays above his position's expected (VOLUME_SHARE connective, EXP_VOLUME_COEFS connective), each extra play valued at the on-ball average.
- **Transition:** passes in transition, as before (Phase 4).

How his passing plays split:
- **Seasons with Synergy (to SYNERGY_LAST_SEASON):** Synergy's counts. On-ball = shots after his passes out of isolation, pick-and-roll and post-ups (Synergy "with passes" less his own scoring) × ONBALL_SHOT_TO_PA, plus his bad passes there. Transition = his transition assists ÷ the league's make rate on transition shots. Connective = the rest. In 2023-24 Synergy stops on March 20: his split is Synergy's share for the part of his games it covers and the prediction for the rest.
- **Other seasons:** three separate linear predictions (on-ball, transition, connective plays) from his play types, assists, rebounds, steals, fast-break assists in the play-by-play, position and NBA.com tracking (dribbles, front-court touches, passes, elbow touches, elbow and paint passes), each clamped at 0. Each share is held within [Floor, 1 − Floor], stretched around the league share on the log-odds scale (Stretch), and the three are scaled to add up to his completed passes.
- **Playoffs:** his regular-season shares (the league's where he has none).
- Transition plays are never fewer than his transition bad passes; his other bad passes split between on-ball and connective in proportion to those plays (Synergy's on-ball bad passes where it counts them).

**Quality by kind:** one padded PPPA per passer. A completed transition pass is worth TR_PPP_RATIO completed half-court passes, and a completed connective pass CN_PPP_RATIO completed on-ball passes (bad passes are set apart first, in each kind): league points per possession on catch plays not set up by an on-ball pass over points per possession after an on-ball pass (Synergy, each season it covers; CN_PPP_RATIO_DEFAULT after).

**Shot-quality estimate (from XFG_FIRST_SEASON on; `scripts/calculate/shot_quality.py`).** Padded PPPA pulls a passer's actual PPPA toward his own shot-quality estimate instead of the league average. The estimate is the expected points per attempt of the shots his passes created, from NBA.com's xFG on the shots he assisted:

```
estimate = (points on his assisted makes + m * v) / (SUM over those makes of 1 / max(xFG, floor for its kind) + m * v / x)
```

- Each assisted make with xFG q stands in for 1/q attempts of that quality, so the sum estimates all the attempts his passes led to, misses included, and teammates' shooting luck mostly cancels out. Points count 2 or 3 per make.
- Makes whose play-by-play descriptor contains one of DRIBBLE_WORDS are left out, to match the one-dribble rule for potential assists.
- **Floor by kind of shot:** so a rare make on a very hard shot can't stand for many attempts, xFG below its kind's floor counts as the floor. Kinds are threes and twos under 3, 3–10, 10–16 and 16+ feet. Each kind's floor is the point only the hardest XFG_FLOOR_PCTL (5%) of the season's shots of that kind fall below, among shots without a dribble word. In 2025-26: threes 0.306, twos under 3 ft 0.275, 3–10 ft 0.140, 10–16 ft 0.327, 16+ ft 0.291. About 3% of assisted makes are lifted. Chosen in `scripts/analysis/xfg_floor_by_kind.py`.
- m = XFG_PRIOR_MAKES extra makes at the league's shot quality (x = league points ÷ league SUM of 1/xFG, v = league points per assisted make). A passer with no assisted makes gets x.
- The points on his assisted makes leave out his shooters' part of their shot quality (passer/shooter split, below).
- PPPA target rescales the estimate to PPPA units (league average = LG_AVG_PPPA), which absorbs free-throw assists, and-ones and the one-dribble share.
- Settings and XFG_PADDING_VOLUME were chosen in `scripts/analysis/xfg_prior_test.py`: the least padding whose year-over-year RMSE is within 0.3% of the best, the same rule used for PADDING_VOLUME.

**Passer/shooter split of shot quality (from XFG_FIRST_SEASON on; `scripts/calculate/passer_shooter_split.py`).** The quality of a shot set up by a pass comes partly from the passer and partly from the shooter (where he stands, how he moves, how he finishes). We split it so each gets credit only for his part:

- **Shots:** assisted makes that can follow a pass within one dribble: catch-and-shoot threes, catch-and-shoot twos (jump shots from SQ_CLOSE_FT feet out) and shots inside SQ_CLOSE_FT feet. Shots after a dribble move (DRIBBLE_WORDS) and putbacks (SQ_PUTBACK_WORDS) are left out.
- **Weights:** each make stands for w = 1 / max(xFG, floor for its kind) attempts, as in the shot-quality estimate.
- **Quality:** y = expected points of the shot (2 or 3 × xFG) − the league average for its kind (SUM points ÷ SUM w).
- **Split:** weighted ridge regression, y = passer part + shooter part, with each player once as passer and once as shooter and the equivalent of XFG_PRIOR_MAKES makes at the league average for every player. Each part is then centred within each kind so both net to zero across the league. In 2025-26 about 90% of the variation is the shooter's (`docs/shot_quality_split_results.md`).
- **Shot quality from passers** (by shooter): SUM over his makes of w × passer part, in points, split into catch-and-shoot and close shots. Added to his scoring baseline (Phases 1b and 4).
- **Shooters' part** (by passer): SUM over his assisted makes of w × shooter part. Taken out of the points in his shot-quality estimate.
- **Spreading across play types.** A shooter's catch-and-shoot and close points go to his play types in proportion to his FGM in each × the share of that play type's makes in that kind of shot × the share of those that are assisted, from the table in `docs/pct_ast_pts_in_pa_spec.md` (transition's catch-and-shoot share from `pct_ast_pts_in_pa.json`). A player with no FGM in those play types gets the league's proportions among the play types where he has a row; a player with no row in any of them gets no change.

**Each passer's share of assisted points within one dribble.** NBA.com's potential assists count only passes followed by a shot within one dribble, but its assisted points count every assist, so we count only the part of his assisted points that came within one dribble. The play-by-play describes each shot; a shot whose description has a dribble word (DRIBBLE_WORDS) counts as after a dribble. Descriptions only roughly track dribbles ("driving" covers one-dribble drives too, and fewer shots were described in early seasons), so we use how far he sits from the league, not his share itself:

- **Arenas.** Each arena's scorekeepers write dribble words more or less often (Golden State's 5.4 times the average in 2013-14, Milwaukee's 0.12; 0.87 to 1.17 in 2025-26). Staging fits, each season, dribble points of shooting team t in arena a = his points × D × team_t × arena_a (D = the league's share of assisted points after a dribble word; arena = the home team's, neutral sites and the 2019-20 Orlando restart as their own groups), matching each team's and each arena's totals in turn; every team plays in every arena, so the two can be told apart. Arena effects average 1 over the league's assisted points (`scripts/stage/passer_dribble.py`, game home teams in `nba_games.parquet` from `nba_pbp_shots.py`).
- Staging counts, per passer, his assisted points in the play-by-play (`pbp_ast__PTS`), those on shots without a dribble word (`pbp_ast__PLAIN_PTS`), and his points within one dribble at an average arena (`pbp_ast__ADJ_PLAIN_PTS` = PTS × (1 − his dribble points / Σ over his assisted makes of points × arena effect)).
- **Predicted ratio** (`scripts/calculate/passer_share_model.py`, coefficients in `config/passer_share_model.json` from `scripts/analysis/fit_passer_share_model.py`): a weighted least-squares line on (1) his assisted points by zone (rim, 3-10 ft, 10-16 ft, 16 ft to the line, corner three; above-the-break three is the base; distances as in the shot zones), (2) the points-weighted catch-first share of his shooters (spot-ups, cuts, rolls and off-screens over those plus isolations, pick-and-rolls, post-ups and handoffs; Synergy up to 2023-24, NBA.com's play types after; each shooter padded 20 possessions toward the league) and (3) his on-ball share (Synergy's made shots after his passes out of isolation, pick-and-roll and post-ups over Synergy's assists; seasons with Synergy only, the version without it after). Each input is padded toward the league's with K_MIX assisted points (chosen on odd against even games, every passer counted equally). Fitted on the measured ratios, 2015-16 on. Mid-range assists lower it most: those shots more often come after the shooter's dribbles.
- Ratio = (ADJ_PLAIN_PTS / league share + K × predicted ratio) / (PTS + K), where league share = Σ ADJ_PLAIN_PTS / Σ PTS and K = PASSER_DRIBBLE_PADDING. Only this season's passes count.
- His share = PCT_AST_PTS_IN_PA × ratio, rescaled so the league's assisted points within one dribble stay PCT_AST_PTS_IN_PA of NBA.com's total, and never above 1. A passer with no play-by-play assisted points gets ratio 1.
- **Seasons.** From PASSER_DRIBBLE_FIRST_SEASON on, the measured ratio padded toward the predicted one. Before it, with arenas taken out, passers' measured shares can't be told apart (`docs/passer_dribble_share_results.md`), so every passer gets his predicted ratio. In 2025-26 the share runs from 0.74 (5th percentile) to 0.90 (95th) for passers with 300+ assisted points. Big men are lowest: their passes often go to guards who then drive or pull up.

**Free throws in passing.** A passing play is a pass that leads to a shot or a shooting foul within one dribble, or a bad pass. Fouls come in two kinds:
- **And-ones** (fouled on a made shot): an ordinary assist and potential assist. Staging counts them per passer from the play-by-play (`pbp_ast__AND1`, `pbp_ast__AND1_FTM`: a made shot and a "1 of 1" free throw by the same shooter at the same moment). The free throw is valued at the league's PTS_PER_AND1_FT, so the shooter's free-throw shooting doesn't count for the passer.
- **Fouled on a missed shot:** NBA.com's free-throw assist. It never includes and-ones (2025-26 game by game). Each is valued at the league's PTS_PER_FT_TRIP.
- **What NBA.com's numbers hold** (checked game by game against the play-by-play, 2013-14 to 2025-26): potential assists include the fouled passes on missed shots up to 2023-24 but not from 2024-25 (team games: potential assists rise about 0.2 per such trip in 2022-23 and 2023-24, and not at all in 2024-25 and 2025-26). AST PTS Created include the free throws of free-throw assists in every season (about 1.5 per free-throw assist), and the made and-one free throw up to 2024-25. NBA.com also counted about half as many free-throw assists in 2017-18 and 2018-19 (regular season and playoffs); his credit uses his count × FT_AST_CREDIT_SCALE, and taking free throws out of NBA.com's assist points still uses NBA.com's count, since that's what they hold.
- So NBA.com's free throws come out of his assist points (free-throw assists at the league's points per trip, his made and-one free throws from the play-by-play) before his share within one dribble applies, and go back in at league values. PCT_AST_PTS_IN_PA is restated over made-shot points: `PCT_AST_PTS_IN_PA * Σ AST_PTS_Created / (Σ AST_PTS_Created − PTS_PER_FT_TRIP * Σ FT assist − Σ and-one FTM)`, regular season. The league trip values come from the season's own play-by-play (`scripts/ingest/nba_pbp_shots.py`); the playoffs use the regular season's (a playoffs has about 150 assisted and-ones, too few for a stable value).

**Calculations (dependency order):**

| Name | Formula | Description | Phase |
|------|---------|-------------|-------|
| Playmaking TOVs | `TurnoversPBP BadPass + BadPassOOB` | Lookup from Turnovers PBP | 3a |
| Transition scoring plays | `[from Phase 2 Scoring Plays]` | Lookup | 3a |
| Transition TOV Total | `[from Phase 2 TOV Total]` | Lookup | 3a |
| Transition Playmaking TOVs | `[from Phase 2]` | Lookup | 3a |
| HC Playmaking TOVs | `Playmaking TOVs - Transition Playmaking TOVs` | Half-court bad passes (on-ball + connective) | 3a |
| FT assist | `AST_Adj - AST - Secondary_AST` | Free-throw assists: passes to a teammate fouled on a missed shot within one dribble | 3a |
| Playmaking Plays ex TOV | `Potential_AST × era factor (POTENTIAL_AST_EARLY/LATE)`, `+ FT assist` from FT_AST_PLAYS_FIRST_SEASON | Playmaking plays excluding turnovers (free throws in passing, below) | 3a |
| Made-shot AST PTS | `AST_PTS_Created - FT assist * PTS_PER_FT_TRIP - and-one FTM` (and-one FTM up to AND1_IN_AST_PTS_LAST_SEASON) | His assist points on made shots | 3a |
| Playmaking Pts | `(Made-shot AST PTS + and-ones * PTS_PER_AND1_FT) * his share within one dribble + FT assist * FT_AST_CREDIT_SCALE * PTS_PER_FT_TRIP` | Total playmaking points (his share within one dribble, above, leaves out assisted points on shots after 2+ dribbles, which aren't potential assists) | 3a |
| Actual PPPA | `Playmaking Pts / Playmaking Plays ex TOV` | Actual points per playmaking action | 3a |
| PPPA target | Before XFG_FIRST_SEASON: `LG_AVG_PPPA`. From XFG_FIRST_SEASON on: the passer's shot-quality estimate (below), rescaled so `SUM(PPPA target * Playmaking Plays ex TOV) / SUM(Playmaking Plays ex TOV) = LG_AVG_PPPA` | What actual PPPA is pulled toward | 3a |
| PPPA (padded) | `(PPPA target * K + Playmaking Pts) / (Playmaking Plays ex TOV + K)`, K = PADDING_VOLUME before XFG_FIRST_SEASON, XFG_PADDING_VOLUME from it on | Stabilized PPPA estimate | 3a |
| on-ball / connective / transition completed passes and bad passes | Passing split (above): completed passes add up to Playmaking Plays ex TOV, bad passes to Playmaking TOVs | | 3a |
| on-ball / connective / transition receiver turnovers | `completed passes * the league's receiver turnover rate` in each (receiver_tovs.py): turnovers that weren't bad passes over possessions ending in a shot or a foul (POSS − TOV). Connective: the catch play types (spot-up, off-screen, handoff, cut, roll/pop), non-pass turnovers as Phase 1. Transition: non-pass transition turnovers (ScoringShareOfTOV, as Phase 2). On-ball: the connective rate × k for isolation, pick-and-roll and post-up, weighted by his passes out of each (Synergy's counts where they exist; else his possessions × the league's passes out per possession). k = Synergy's turnover rate after passes out of that play type over its rate on all catch plays (about 0.69, 1.01, 0.68); seasons without full Synergy on-ball files use the nearest season with them | Passes the receiver turned over instead of shooting, at the league's rate: passing plays worth nothing, with the turnover penalty, not his turnovers | 3a |
| est on-ball / connective / transition passing plays | `completed passes + bad passes + receiver turnovers` in each | | 3a |
| Total playmaking plays | `Playmaking Plays ex TOV + Playmaking TOVs + receiver turnovers` | | 3a |
| completed on-ball / connective / transition passes | `plays - bad passes - receiver turnovers` in each (transition bad passes: Phase 2) | | 3b |
| denom | `completed on-ball + completed connective * CN_PPP_RATIO + completed transition * TR_PPP_RATIO` | His completed passes in on-ball-pass units: the ratios compare completed passes, so a context where he throws more bad passes doesn't get more points per completed pass | 3b |
| Est. Actual HC PPPA | `Playmaking Pts / denom` | Actual points per completed on-ball pass | 3b |
| Est. on-ball / connective / transition passing points | `completed passes * Est. Actual HC PPPA * (1, CN_PPP_RATIO, TR_PPP_RATIO)` | Add up to Playmaking Pts | 3b |
| HC / CN / TR padded PPPA | `PPPA (padded) * Playmaking Plays ex TOV / denom * (1, CN_PPP_RATIO, TR_PPP_RATIO) * completed passes / plays` in each | Stabilized points per passing play in each kind, bad passes and receiver turnovers counted as plays worth nothing; add up (× plays) to his padded points | 3b |
| ↓ | **OB_AVG_PPP, OB_TOV_RATE and OB_NET_PPP computed here (Computed parameters)** | | |
| xTOV | `est on-ball passing plays * OB_TOV_RATE` | Expected turnovers | 3b |
| On-ball padding adjustment | `est on-ball passing plays * SUM(HC padded PPPA * est on-ball passing plays - Est. on-ball passing points) / SUM(est on-ball passing plays)` | The league's net gain from padding, per on-ball passing play. We pull each passer toward the target, and the pulls don't cancel: passers with few passes, pulled most, are mostly below the target | 3b |
| On-ball passing PAB | `HC padded PPPA * on-ball plays + TOV_PENALTY * (on-ball bad passes + receiver turnovers) - on-ball plays * OB_AVG_PPP - TOV_PENALTY * xTOV - On-ball padding adjustment` | On-ball passing points above the on-ball average. Each bad pass or receiver turnover costs the baseline play it replaced plus the turnover penalty | 3b |
| Connective expected plays (E) | EXP_VOLUME_COEFS connective cubic at his position index × his possessions, rescaled so E adds up to the league's connective plays | As for the off-ball play types | after 3b |
| Connective passing PAB | `CN padded PPPA * n + TOV_PENALTY * (connective bad passes + receiver turnovers) - ((n - x) * cn_avg + x * OB_AVG_PPP) - TOV_PENALTY * ((n - x) * cn_tov_rate + x * OB_TOV_RATE) - connective padding adjustment`, n = connective plays, x = VOLUME_SHARE connective × (n − E), cn_avg and cn_tov_rate = the league's connective points (actual) and bad passes + receiver turnovers per play | Off-ball: Connect rPC. Nets to zero across the league | after 3b |

**Outputs used downstream:** Playmaking Plays ex TOV, Total playmaking plays, est on-ball / connective / transition passing plays and points, on-ball and connective passing PAB, OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP.

---

### Phase 4: Transition Playmaking

Second pass of Transition. Adds playmaking columns and computes relative relative points created with scoring/playmaking decomposition.

**Inputs:** Phase 2 per-player columns, Phase 3 outputs, on-ball averages, TOV_PENALTY

**Note on column context:** All columns below belong to the Transition player DataFrame. Names like "Playmaking Plays" here refer to Transition-specific values, not the Passing tab values from Phase 3.

**Per-player calculations (dependency order):**

| Name | Formula | Description |
|------|---------|-------------|
| Playmaking Plays | `[from Phase 3: est transition passing plays]` | |
| Playmaking Points | `[from Phase 3: Est. Transition playmaking points]` | Actual; used for PC and the league transition average |
| Padded playmaking points | `Playmaking Plays * TR padded PPPA` | Used for rPC, as half-court playmaking uses HC padded PPPA |
| Padding adjustment | `Playmaking Plays * SUM(Padded playmaking points - Playmaking Points) / SUM(Playmaking Plays)` | The league's net gain from padding, per transition passing play, as in the half court |
| Playmaking TOVs | `TOV Total - Scoring TOVs` | Transition playmaking turnovers |
| Transition PC | `Playmaking Points + PTS` | Total points created |
| Transition Total Plays | `Scoring Plays + Playmaking Plays` | All transition plays |
| Transition Poss/100 | `100 * Transition Total Plays / Possessions Played` | |
| TOV penalty | `(TOV Total + receiver turnovers) * TOV_PENALTY` | His transition passes' expected receiver turnovers (Phase 3a) aren't his turnovers but cost the penalty |
| PC w/ TOV penalty | `PTS + Padded playmaking points + TOV penalty` | |
| ↓ | **lg_tr_avg_ppp and lg_tr_tov_rate computed here, over players with an NBA.com transition row** | |
| Expected plays (E) | See Phase 1, "Expected plays" | On Transition Total Plays |
| Extra plays | `0.80 * (Transition Total Plays - E)` | Share from VOLUME_SHARE |
| PC baseline | `(Total Plays - Extra) * lg_tr_avg_ppp + Extra * OB_AVG_PPP` | Expected points at baseline |
| xTOV | `(Total Plays - Extra) * lg_tr_tov_rate + Extra * OB_TOV_RATE` | Expected total TOVs |
| Volume credit | `Extra * (lg_tr_avg_ppp + TOV_PENALTY * lg_tr_tov_rate - OB_NET_PPP)` | Reported; already inside the baseline |
| Baseline PPP | `PC baseline / Transition Total Plays` (`lg_tr_avg_ppp` when there are no plays) | Same formula as the off-ball play types |
| baseline xTOV penalty | `xTOV * TOV_PENALTY` | |
| PC baseline w/ xTOV | `PC baseline + baseline xTOV penalty + shot quality from passers + Padding adjustment` (shot quality from XFG_FIRST_SEASON on, Phase 3) | |
| Relative relative points created | `PC w/ TOV penalty - PC baseline w/ xTOV` | Value added |
| rPC/g | `Relative relative points created / GP` | Checksum input |

**Scoring / Playmaking decomposition:**

| Name | Formula | Description |
|------|---------|-------------|
| Scoring PC w/ TOV penalty | `PTS + TOV_PENALTY * Scoring TOVs` | |
| xPlaymaking TOVs | `xTOV * Playmaking Plays / Total Plays` | Expected TOVs split by plays, like PC baseline |
| xScoring TOVs | `xTOV - xPlaymaking TOVs` | |
| Scoring PC baseline w/ xTOV | `PC baseline * Scoring Plays / Total Plays + TOV_PENALTY * xScoring TOVs + shot quality from passers` | All of PC baseline when Total Plays = 0 |
| Scoring relative points created | `Scoring PC w/ TOV penalty - Scoring PC baseline w/ xTOV` | → Final output |
| Scoring rPC/g | `Scoring relative points created / GP` | Checksum input |
| Playmaking PC w/ TOV penalty | `Padded playmaking points + TOV_PENALTY * (Playmaking TOVs + receiver turnovers)` | |
| Playmaking PC baseline w/ xTOV | `PC baseline * Playmaking Plays / Total Plays + TOV_PENALTY * xPlaymaking TOVs + Padding adjustment` | |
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

---

### Phase 5: On-ball volume part

Every on-ball play starts at the on-ball average (OB_NET_PPP). The volume part credits a player for the plays he took from his teammates' weakest options, and charges him for the plays the team gave to others when he took fewer than his share. Code: `scripts/calculate/onball_volume.py`, called from Phase 6.

**Inputs:** Phase 1 on-ball Scoring Plays (ISO + PNRBH + Post-UP + Misc), Phase 3 est on-ball passing plays, General PBP (Possessions)

```python
on_ball_plays = SUM(ISO + PNRBH + PostUp + Misc Scoring Plays) + est on-ball passing plays   # per player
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

**Who gets one:** every player with possessions who appears in at least one category. His on-ball plays include play types NBA.com doesn't list for him, filled in staging. Players without play-by-play possessions get no volume part.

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
| Tm | His latest team (the team of his last game), from NBA.com's game log |
| Teams | Every team he played for, in the order of his last game with each, joined by a slash ("CHI/SAC"; one team: "LAL"), from NBA.com's game log. The tables show 2TM or 3TM with a pop-up of the teams, and the Team page lists him on each |
| Games | Per Game general → GP |
| Minutes | Per Game general → Min |
| Possessions | General PBP → OffPoss |
| Years experience | BBI stuff |

**Has data? flags** (boolean, from checking player existence in each source). Individual play-type flags (ISO, Spot-Up, …) are true only for a row NBA.com listed (today or an earlier day). Categories count filled play types too, so every player in the game log has them.

| Flag | True if player exists in… |
|------|---------------------------|
| On-ball | any of ISO, PNRBH, Post-UP, Misc, or on-ball passing plays > 0, or an on-ball volume part (Phase 5) |
| Off-ball: Space | any of Spot-Up, Off-Screen, Handoffs, Roll&Pop |
| Off-ball: Crash | any of Open Rim, Putbacks, Roll&Pop |
| Off-ball: Connect | connective passing plays > 0 |
| Transition | Transition |
| Passing | half-court or transition passing plays > 0 |
| Any category | OR of all above |
| All | AND of all above except Off-ball: Connect and Passing |

**Category groupings** (each gets PC, Plays, rORTG, rPC in /g, /36, /75):

| Category | Source playtypes | PC = | Plays = | rPC = |
|----------|-----------------|-------|---------|------|
| On-ball | ISO + PNRBH + Post-UP + Misc + on-ball passing | SUM(PTS) + Est. on-ball passing points | SUM(Scoring Plays) + est on-ball passing plays | SUM(PAB) + On-ball passing PAB + volume part |
| Off-ball: Space | Spot-Up + Off-Screen + Handoffs + pops (Roll&Pop) | SUM(PTS) | SUM(Scoring Plays) | SUM(PAB) |
| Off-ball: Crash | Open Rim + Putbacks + rolls (Roll&Pop) | SUM(PTS) | SUM(Scoring Plays) | SUM(PAB) |
| Off-ball: Connect | Connective passing | Est. connective passing points | est connective passing plays | Connective passing PAB |
| Transition | Transition (Phase 4) | Transition PC | Transition Total Plays | `tr_pc` = Scoring relative points created + Playmaking relative points created |

**Roll and Pop.** We value Roll/Pop as one play type (Phase 1b): after the screen, the player chooses whether to roll or pop, so we compare his combined plays with one baseline. For display we split it into rolls, which count in Off-ball: Crash, and pops, which count in Off-ball: Space (`roll_pop_parts`):

| | Rolls | Pops |
|---|---|---|
| Shots | Inside 10 ft, and 10-16 ft off the dribble or on the move (a short roll into a floater or pull-up) | From 16 ft out (every three), and 10-16 ft catch-and-shoot (a short pop to the elbow) |
| Points | Their shots' points and every free throw | Their shots' points |
| Plays | Their shots, their share of his turnovers (by shots) and every free-throw trip | Their shots and their share of his turnovers |
| rPC | Points − baseline + turnover charge, with his Roll/Pop baseline points and expected turnovers times the part's share of his plays | Same |

So rolls + pops = Roll/Pop in points, plays, turnovers and rPC. The shots come from the shot-zone estimate (Shot zones by context, below): his pops' share of his estimated Roll/Pop attempts, and of its two-point makes, applied to his real attempts and makes. Pops get at least his made threes, and neither part gets more makes than attempts. A player without an estimate gets the season's shares. Before 2013-14 there's no camera tracking, so for this split we run the same estimate with two changes. Each player's catch-and-shoot and pull-up counts are what's typical for his play types: each play type's catch-and-shoot shares in the starting table (below), weighted by his shots in each, with makes at 2013-14's league percentages on each kind. His threes in each play type come from Synergy. We tested this on 2013-14 to 2023-24 against the estimate with tracking: a typical player's pops' share came out within 6 percentage points of it (90% of players within 13), and slightly lower on average (by 5.5 points). We show shot zones by play type only from 2013-14 on.

Rolls are mostly shots at the rim, so with one baseline per play they come out above it across the league and pops below it. Off-ball: Crash ends above zero for the league and Off-ball: Space below by the same amount (2025-26: +0.36 and −0.36 points per team game; 2016-17: +0.53 and −0.53), so the two together net to zero.

**Aggregates:**

| Aggregate | Definition |
|-----------|------------|
| Total | Half court + Transition |
| Half court | On-ball + Off-ball |
| Off-ball | Space + Crash + Connect |
| Scoring | All 11 playtypes: PTS / Scoring Plays / PAB (standard) or **Scoring relative points created only** (`tr_sc_pc`) for Transition; rPC also includes the scoring part of the volume part |
| Playmaking | PC = Est. on-ball + connective + transition passing points, Plays = Total playmaking plays, rPC = On-ball passing PAB + Connective passing PAB + **Transition Playmaking relative points created** (`tr_pm_pc`) + the playmaking part of the volume part |
| % Playmaking | Playmaking Plays / Total Plays (stored 0-100, like the other percentages) |

**Identity (holds exactly):**

```
Scoring rPC + Playmaking rPC = Total rPC
```

Scoring and Playmaking together cover all five category PCs (On-ball + Space + Crash + Connect + Transition), and the volume part is split between them:
- Scoring rPC = SUM(10 HC scoring PABs) + `tr_sc_pc` + scoring part of the volume part
- Playmaking rPC = `ob_playmaking_pab` + `cn_playmaking_pab` + `tr_pm_pc` + playmaking part of the volume part

**Creation usage metrics:**

| Column | Formula |
|--------|---------|
| Total creation usage | `(Total Plays/g * Games) / Possessions` |
| On-ball creation usage | `(On-ball Plays/g * Games) / Possessions` |
| Off-ball creation usage | `(Off-ball Plays/g * Games) / Possessions` |
| Transition creation usage | `(Transition Plays/g * Games) / Possessions` |
| Off-ball: Space / Crash / Connect creation usage | `(that context's Plays/g * Games) / Possessions` |
| Scoring / Playmaking creation usage | `(Scoring or Playmaking Plays/g * Games) / Possessions`. They add up to Total creation usage |
| On-ball share | `On-ball Plays/36 / ((36/48) * 90)` |

**Scoring and playmaking parts of On-ball and Transition.** Each part has PC (/g, /36, /75), rPC (/g, /36, /75), rORTG and creation usage. The two parts add up to their context in PC, rPC, plays and creation usage.

| Part | PC | rPC | Plays |
|------|----|-----|-------|
| On-ball Scoring | SUM(PTS from ISO, PNRBH, Post-UP, Misc) | SUM(PAB from ISO, PNRBH, Post-UP, Misc) + scoring part of the volume part | SUM(scoring plays) over the same play types |
| On-ball Playmaking | `est_ob_pm_pts` (Phase 3) | `ob_playmaking_pab` + playmaking part of the volume part | `est_ob_pm_plays` |
| Transition Scoring | Transition PTS | `tr_sc_pc` (Phase 4) | Transition scoring plays |
| Transition Playmaking | `tr_pm_pts` (Phase 4) | `tr_pm_pc` (Phase 4) | Transition playmaking plays |

rORTG = 100 × rPC / plays and creation usage = plays / Possessions, as for the contexts, with the same 5-play rule for rORTG (below). On-ball Scoring rPC and On-ball Playmaking rPC also come in /36 and /75 (the On-ball parts' rPC columns are listed once). On-ball Playmaking and Transition Playmaking also have Plays in /g, /36 and /75 (`est_ob_pm_plays`, `tr_pm_plays`); with Off-ball: Connect Plays they add up to Playmaking Plays. Off-ball Scoring is Off-ball less Off-ball: Connect (Space + Crash: `sp_` and `cr_` PC, plays and rPC summed), with PC, rPC and Plays in /g, /36 and /75, rORTG and creation usage; On-ball Scoring + Off-ball Scoring + Transition Scoring = Scoring.

**What drives rPC** (`driver_columns`). Four columns show what makes up a player's rPC: how efficiently he shot (rTS) and passed (rPE) compared with the league in that context and with what we'd expect for his volume, how often he turned the ball over (rTOV), and how many plays he ran (rPlays). They explain rPC but aren't built to add up to it.

Each is built from the groups of plays that rPC compares with one league average:

| Group | His plays | Shown in |
|---|---|---|
| On-ball shots | Scoring plays in ISO, PNRBH, Post-UP and Misc (rPC uses one on-ball average) | On-ball, Scoring |
| On-ball passes | `est_ob_pm_plays` | On-ball, Playmaking |
| Each off-ball play type | Scoring plays in Spot-Up, Off-Screen, Handoff and pops (Space); Open Rim, Putbacks and rolls (Crash). Rolls and pops are judged against Roll/Pop's league average, with his Roll/Pop volume part, shot quality and expected plays split by their plays | Off-ball, Space or Crash, Scoring |
| Connective passes | `est_cn_pm_plays` | Off-ball, Off-ball: Connect, Playmaking |
| Transition shots / passes | Transition scoring plays / `tr_pm_plays` | Transition, Scoring / Playmaking |

A context adds up its groups, and Total adds up all of them. Shots are scoring plays less scoring turnovers; passes are passing plays less bad passes.

| Column | Contexts | Formula |
|---|---|---|
| {context} rTS | Total, On-ball, Off-ball, Off-ball: Space, Off-ball: Crash, Transition | (points − baseline points) / (2 × the larger of his shots and his share of shots). Baseline points = his shots × the group's league points per shot × opponent scale (playoffs) + shot quality from his passers (`sq_adj`) − the volume part rPC gives the group (on-ball: the scoring part of the volume part; off-ball play types: `volume_credit`; transition: `volume_credit` × his share of transition plays that are scoring plays) |
| {context} rPE | Total, On-ball, Off-ball: Connect, Transition | (pass value − baseline) / (2 × the larger of his passes and his share of passes). Pass value = padded passing points + TOV_PENALTY × receiver turnovers, as in rPC (`hc_padded_pppa`, `cn_padded_pppa` or `tr_padded_pppa` × passing plays). Baseline = his passes × the group's league pass value per pass × opponent scale − the volume part (on-ball: the playmaking part; connective: `cn_volume_credit`; transition: the rest of `volume_credit`) |
| {context} rTOV | Total, On-ball, Off-ball, Off-ball: Space, Off-ball: Crash, Off-ball: Connect, Transition, Scoring, Playmaking | (his turnovers − expected turnovers) / plays, so lower is better. His turnovers are scoring turnovers and bad passes (receiver turnovers are his teammates'); expected = each group's plays × the league's rate of the same in that group. 10% against an expected 9% is +1.0; 6.5% against 9% is −2.5 |
| {context} rPlays | The same nine, /g, /36 and /75 | Plays − expected plays. On-ball: the equal share (Phase 5) per 75 × his Possessions / 75; off-ball play types, connective passing and transition: rPC's expected plays for his position (Volume credit, above). For Scoring and Playmaking, the on-ball and transition expected plays are split by the league's shares of scoring and passing plays. A count of plays, not points |

**His share of shots and passes.** His share of plays in a group is the plays we don't hold him responsible for: E + (1 − share) × (plays − E), with E his expected plays and share the group's volume share (OB_VOLUME_SHARE on the ball; VOLUME_SHARE off it and in transition). On the ball it's split between shots and passes by the league's on-ball scoring share. His share of shots = his share of plays × the group's league shots per play; his share of passes the same with passes. A player who shoots less than his share leaves the rest of his share to teammates, at the cost the volume part measures, so his rTS covers his whole share: his own shots and the ones he left. A player above his share is judged on his own shots.

rTS, rPE and rTOV are percentage points (× 100), like TS%, shown with a sign, and are null under 10 shots, passes or plays in the context (`MIN_PLAYS_RORTG`).

The website shows rORTG, rTS, rPE, rTOV and rPlays as cORTG, cTS, cPassEff, cTOV% and cPlays ("context-relative"), because elsewhere rTS and rORTG usually mean compared with the league average. We measure them against the baseline for his kinds of plays and volume instead. The CSV columns keep the r names; rPC keeps its name on the site too.

**Box-score stats by context** (On-ball, Off-ball, Off-ball: Space, Off-ball: Crash, Off-ball: Connect, Transition). Points, Assists and Turnovers come in /g, /36 and /75; Assists only for On-ball, Off-ball: Connect, Off-ball (= Connect) and Transition; Off-ball: Connect has no Points (it's passing).

| Column | Source |
|--------|--------|
| {context} Points | SUM(PTS) over the context's play types (free throws included). On-ball is his own scoring in ISO, PNRBH, Post-UP and Misc, plus his made free throws in no play type (technicals, `nba_ft__OUTSIDE_FTM`); points he set up are in Assists. Transition = transition PTS. His contexts add up to his box-score points. Free throws in no play type come from no play of his, so they aren't in PC or rPC |
| On-ball / Off-ball: Connect / Transition Assists | His NBA.com assists × that kind's passing points / (on-ball + connective + transition passing points). Points rather than plays, since assists are made shots and points track them more closely than passes that might lead to a shot. With no passing points, the league's shares |
| {context} Turnovers | SUM(Scoring TOVs) over the context's play types (Phase 1a). On-ball adds his on-ball bad passes (`ob_playmaking_tovs`); Off-ball: Connect is his connective bad passes (`cn_playmaking_tovs`), also in Off-ball; Transition is NBA.com's transition turnovers (`tov_total`, passes included) |
| Scoring Points | On-ball + Off-ball + Transition Points: his box-score points. /g, /36, /75 |
| Scoring Turnovers | On-ball + Off-ball + Transition Turnovers − Playmaking Turnovers: every turnover other than a bad pass. /g, /36, /75 |
| Playmaking Assists | His NBA.com assists (On-ball + Off-ball: Connect + Transition Assists). /g, /36, /75 |
| Playmaking Turnovers | His bad passes: `ob_playmaking_tovs` + `cn_playmaking_tovs` + Transition playmaking turnovers (Phase 4). /g, /36, /75 |
| {context} eFG% | (SUM(FGM) + 0.5 × SUM(3PM)) / SUM(FGA) over the context's play types |
| {context} TS% | SUM(PTS) / (2 × (SUM(FGA) + 0.44 × FTA)) over the context's play types. NBA.com gives free-throw points by play type but not attempts: made free throws in a play type are PTS − 2 × FGM − 3PM, and FTA = those made free throws / his season FT% (the league's if he made none). This assumes he shoots free throws equally well in every context. Technical free throws are in no play type, so they aren't in any context's TS%. Total TS% is his box score: PTS / (2 × (FGA + 0.44 × FTA)). Null under 5 true shooting attempts (FGA + 0.44 × FTA; `MIN_SHOTS`) |
| Transition playmaking ratio | Transition playmaking plays / Transition Plays. On-ball playmaking ratio is est. HC playmaking plays / On-ball Plays |

Assists split between On-ball and Transition are estimates; their sum is his real total. Each player's points, assists and turnovers over all contexts add up to his box score (staging fills the play types NBA.com doesn't list).

**Shot zones by context** (`scripts/calculate/shot_zones.py`). Zones: 0-3 ft, 3-10 ft, 10-16 ft, 16 ft-3PT, 3PT. For each context and zone: `{context} {zone} shot share` (share of the context's FGA in that zone) and `{context} {zone} eFG%`. `Total {zone} shot share` and `Total {zone} eFG%` are his real numbers from NBA.com (Shot zones, under Raw Data Sources; eFG% = FG% for twos, 1.5 × FG% for threes). The context columns are estimates: NBA.com doesn't say which play type each shot came from. Before 2013-14 only the Total columns are published: the estimate needs camera tracking's catch-and-shoot and pull-up numbers, which start in 2013-14 (the play-by-play's dribble words rise from 5% of jump shots in 2005-06 to 27% in 2016-17, mostly a change in how scorekeepers wrote them, so they can't stand in).

We know, for each player, his FGA, FGM and 3PM in each play type; his FGA and FG% in each zone; and his catch-and-shoot and pull-up twos and threes. We start from a league-wide table of how each play type's shots split, fitted to the play-by-play (*How we set the table*, below), and adjust each player's numbers until they match his own totals:

| Play type | 0-3 | 3-10 | 10-16 | 16-3PT | Catch-and-shoot share of 2-pt jumpers | Catch-and-shoot share of 3s |
|---|---|---|---|---|---|---|
| ISO | .28 | .42 | .15 | .16 | 0 | 0 |
| PNRBH | .51 | .27 | .11 | .11 | 0 | 0 |
| Post-UP | .19 | .28 | .52 | .02 | .17 | 0 |
| Misc | .56 | .10 | .13 | .21 | 0 | 0 |
| Roll and Pop | .57 | .24 | .10 | .10 | .40 | 1.00 |
| Handoffs | .41 | .47 | .05 | .07 | .50 | .09 |
| Spot-Up | .37 | .22 | .17 | .24 | .48 | .59 |
| Off-Screen | .44 | .22 | .14 | .21 | .33 | 1.00 |
| Open Rim | .85 | .15 | 0 | 0 | – | – |
| Putbacks | .82 | .18 | 0 | 0 | – | – |
| Transition | .64 | .17 | .12 | .07 | .13 | .49 |

Zone shares are shares of the play type's two-point attempts; his 3PA per play type are worked out first. ISO, PNRBH and Misc have no catch-and-shoot shots; Post-UP has catch-and-shoot twos (a pass out of the post and back) but no catch-and-shoot threes. These are starting numbers: after each player's grid is scaled to his own totals, the league's shares differ (for example, Spot-Up threes come out 90-96% catch-and-shoot, because players' tracking totals say so).

1. **Threes.** We split his 3PM in each play type into catch-and-shoot and pull-up makes, starting from the table and adjusting until his catch-and-shoot and pull-up makes match his tracking totals. We then estimate his 3PA in each play type two ways:
   - (a) those makes ÷ his own 3P% on each kind of three (the league's only where he has no attempts of that kind);
   - (b) his FGA there − his 2PM there ÷ the 2P% we expect there: the table's zone mix at his zone FG%, times the play type's league factor (below).

   Each can be off through luck (how many attempts a given number of makes takes: makes × (1 − p) / p²) and because the percentage it uses isn't exactly his in that play type. We blend them, each counting in proportion to 1 / its expected error squared, where expected error squared = luck + (makes / p² × TAU)², TAU = how far the real percentage typically sits from the one we use. We sized TAU from the data (`scripts/analysis/fit_shot_zone_blend.py`, results in `docs/shot_zone_blend_results.md`): over 28,647 player play types from 2013-14 to 2025-26, (a) and (b) disagree only about as much as luck predicts, once the league factor is in. TAU_3PCT = 0 (his catch-and-shoot or pull-up 3P% holds in each play type beyond luck) and TAU_2PCT = 0.022 (the expected 2P% is off by about 2 points). Open Rim and Putbacks use (a) only. 3PA can't be fewer than his 3PM or leave fewer twos than his 2PM, and over all play types they add up to his real 3PA. His 3PA by play type also meet the minimums from shot descriptions (below). Each play type's 3PA is split into catch-and-shoot and pull-up to match his tracking 3PA by kind.

   *League factor.* For each play type, the league's 2P% over the 2P% the table's zone mix gives at each player's zone FG% (2PA from (a)). It covers what the table gets wrong for the league and how a zone's FG% differs by play type: a cut at the rim goes in more often than a drive at the rim. 2024-25: ISO 0.85, PNRBH 0.86, Post-UP 1.05, Misc 0.69, Roll and Pop 0.96, Handoffs 0.85, Spot-Up 0.97, Off-Screen 0.76, Open Rim 0.99, Putbacks 0.86, Transition 1.08. Each moves by at most 0.18 across 2013-14 to 2025-26.
   A player with threes but no 3PM in any play type gets his 3PA spread by each play type's league 3PM per FGA.
2. **Twos.** His 2PA in each play type (FGA − 3PA) are spread across 0-3, 3-10, 10-16 and 16 ft-3PT, with the two mid-range zones split again into catch-and-shoot and pull-up. We start from the table and, for 30 rounds, scale in turn to his tracking split of catch-and-shoot vs pull-up two-point jumpers, to his real 2PA in each zone, to the minimums from shot descriptions, and to his 2PA in each play type; then 30 more rounds without the catch-and-shoot split, ending on the play types. The catch-and-shoot split comes second because it can be impossible to meet: his tracking can show more catch-and-shoot twos than his off-ball play types hold. Zone totals are scaled to his play-type FGA first, because play types miss 1-4% of shots.
3. **Makes.** 2PM are spread the same way, starting from his FG% in each zone (mid-range split by his catch-and-shoot vs pull-up 2P%) times the play type's league factor, and matching his 2PM by play type and by zone, and the minimums for makes. No cell gets more makes than attempts. We cap each play type's FGM at its FGA and 3PM at its FGM first.
4. **Contexts.** We add up the play types in each context.

*Minimums from shot descriptions.* The play-by-play describes many shots ("Tip Layup Shot", "Running Dunk", "Pullup Jump Shot"), and a description tells us which play types the shot can have come from. Not every shot from a play type is described, so each description sets a minimum, not a total: in each zone, his estimated shots in the play types a description allows are at least his shots with that description. Attempts and makes have separate minimums (except made threes, which we know by play type). A shot takes the first row it matches (DESCRIPTION_RULES in `shot_zones.py`; words matched in the shot type and descriptor, lower case, spaces and hyphens removed):

| # | Words | Can only be | Ruled out |
|---|---|---|---|
| 1 | tip, putback | Putbacks | |
| 2 | the fast-break tag, or running (2015-16 on) | Transition | |
| 3 | cutting (2015-16 on) | Open Rim, Off-Screen, Roll and Pop | |
| 4 | alley-oop | | ISO, PNRBH, Post-UP, Spot-Up, Putbacks |
| 5 | pull-up | | Open Rim, Putbacks, Post-UP |
| 6 | step back | | Open Rim, Putbacks |
| 7 | turnaround, fadeaway (not hooks) | | Open Rim, Putbacks |
| 8 | hook | | Spot-Up, Handoffs, Open Rim, Off-Screen |
| 9 | driving, floating, finger roll, reverse | | Putbacks |

The minimums nest: a row's minimum in a zone also counts the shots of every row whose play types fall inside its own (running shots count toward the alley-oop row, which allows Transition). Whenever his shots in a row's play types fall below its minimum in a zone during the scaling, we raise them to it and take the difference from his other play types in that zone, in proportion, so the zone's total stays the same; for threes, the same within his 3PA by play type, each kept within its bounds. A minimum is first cut to what his play types and the zone can hold. 2024-25 shots by row: 4.5%, 11.6%, 4.5%, 1.2%, 11.6%, 5.5%, 4.5%, 2.7%, 22.9%; 30.9% have no description. Earlier seasons have fewer descriptions (72.6% of 2013-14 shots have none), and the fast-break tag is only on the live play-by-play (2019-20 on), so the minimums there are looser. Before 2015-16 "running" and "cutting" meant something else (`docs/filling_every_cell_plan.md`, 3b), so we don't use them. The build reports the minimums the estimate misses by more than half a shot: in 2024-25, 515 of 28,263 (580 shots in all), where his play types or the zone can't hold them or the scaling stops short of them.

Each player's estimates add up to his real attempts in every zone, except where his play-type numbers can't hold them (for example, more threes than his play-type FGA minus his 2PM allow). That leaves 0.03-0.08% of the league's shots off their real zone, mostly for low-volume players; no player with 200+ play-type FGA is off by more than 1.3% of his shots (2013-14, 2019-20 and 2025-26). Shot shares are null when the context has no shots. eFG% in a zone is null when the player has fewer than 5 attempts there (`MIN_SHOTS`; estimated attempts for a context, his real ones for Total): with 1-4 shots it swings between 0 and 150.

**Shot chart file** (`assets/data/shot-chart/shot-chart-{year}.csv`, combined into `assets/data/shot-chart-combined.csv` by `scripts/build_master.py`). Kept apart from the season CSV so the stats tables don't download it; only the Player Snapshot page needs it. Same rows and key columns (Player, Year, Season type, Tm) as the season CSV. Values are season totals and percentages (0-100). Besides the zones, Total, each context and each play type have FG% (null under 5 attempts), 3PT FG% (the 3PT zone's eFG% / 1.5) and FTA. Total's FTA and FT% are his box score; a context's or play type's FTA is its free throws made (its points less 2 × FGM less 3PM) over his season FT%, as for TS%. Technical free throws are in no play type, so the contexts' FTA don't add up to Total's.

**Files the website loads** (`scripts/site/build_site_data.py`, `scripts/site/build_peaks.py`). The season CSVs, the shot chart files and both combined CSVs keep full precision for the tests and analysis. The pages load copies with each number rounded to the digits the stat tables show: rPC 2; PC, plays, points, assists, turnovers, rORTG, rTS, rPE, rTOV, rPlays and percentages 1; shot and free-throw attempts, games, minutes and possessions whole numbers. Rounding matches the page's `toFixed()` (halves away from zero, on each number's exact value), so every value shows the same as from the full files; tiny negatives show 0.00 rather than -0.00.

| File | Pages |
|------|-------|
| `assets/data/site/{season}.csv`, about 0.7 MB | League, Team, Player Snapshot |
| `assets/data/site/{season}-shots.csv` | Player Snapshot (shot chart) |
| `assets/data/league-table-site.csv`, every season, about 10 MB (34 MB at full precision); `league-table-site-playoffs.csv`, every playoffs | Player Career, All-time leaders |
| `assets/data/site/index.json`: the seasons, and each player's seasons with 600+ possessions | League, Team and Player Snapshot menus |
| `assets/data/site/colour-ranges.json`: each column's colour scale | Every stat table |
| `assets/data/all-time-peaks.csv`: for each season type and span (his 1, 3, 5 or 7 best seasons by Total rPC/g; his best 3, 5 or 7 in a row, one year allowed in between: in the regular season one that doesn't count, in the playoffs one he played 2 playoff games or fewer), one row per player with such a span. Only seasons with the League table's minimum of possessions count. Each row has the span's seasons, which the page shows as end years (2015-16: 16), their estimated play-type shares, and the League table's Overall stats over the span. Each stat weights the seasons by how much he played: /g columns by games, creation usage by possessions, rORTG and rTOV by plays, rTS by shots and rPE by passes. So Total rPC/g is all his rPC over all his games, and the contexts add up to it | All-time peaks |

Colour scales: for each column, its 2nd and 98th percentile over player-seasons with 1,000+ possessions in every season (the shown, rounded values), so a colour means the same thing on every page and a few extreme seasons don't wash out the rest. Values beyond them get the end colour; a column with no spread there has no scale.

| Column | Source |
|--------|--------|
| Total FGA, Total eFG% | His box score: FGA, and (FGM + 0.5 × 3PM) / FGA. eFG% null under 5 attempts |
| {context} FGA | His attempts over the context's play types (the same totals as {context} eFG% in the season CSV, which holds the contexts' eFG%) |
| {play type} FGA, {play type} eFG% | His attempts in the play type, and (FGM + 0.5 × 3PM) / FGA there. eFG% null under 5 attempts |
| Total {zone} FGA | His real attempts in the zone (NBA.com) |
| {context} {zone} FGA | Estimated attempts: the sum over the context's play types of the estimate above. Contexts: On-ball, Off-ball, Off-ball: Space, Off-ball: Crash, Transition |
| {context} 16 ft-3PT catch-and-shoot %, {context} 3PT catch-and-shoot % | Estimated catch-and-shoot attempts in the zone / estimated attempts there, Total included (over all play types). Null under 5 attempts |
| {play type} {zone} FGA, {play type} {zone} eFG% | The estimate for one play type: ISO, PnR ball handler, Post-up, Misc, Roll, Pop, Handoff, Spot-up, Off-screen, Cut, Putbacks (Roll and Pop: Roll/Pop split as in "Roll and Pop" above). eFG% null under 5 attempts |

His catch-and-shoot and pull-up totals are real (NBA.com tracking); how they split between play types comes from the starting table. ISO, PNRBH and Misc never catch and shoot and Post-UP never catches and shoots threes, so On-ball 3PT catch-and-shoot % is always 0; Cut and Putback threes are all catch-and-shoot, so Off-ball: Crash 3PT catch-and-shoot % is always 100.

*Check.* NBA.com's per-shot data names the assister on every make. We measured how often makes are assisted in each play type and kind of shot (catch-and-shoot shots every time, ISO and PNRBH shots never, Transition shots inside 10 ft 64% of the time; `docs/filling_every_cell_plan.md`, 3c). These rates turn a player's estimated makes into expected assisted and unassisted makes in each zone, which we compare with his real ones. Over every player from 2013-14 to 2025-26, weighted by FGA, the estimate puts 4.7% of assisted and 6.9% of unassisted makes in the wrong zone; starting every play type from the same mix puts 6.0% and 10.3% there. The rates are the league's, so part of the gap is not error: a point guard's own fast breaks are assisted less often than the league's Transition shots at the rim.

*How we set the table* (`scripts/analysis/fit_starting_table.py`, results in `docs/starting_table_fit.md`). The table holds the numbers that do best on the check above over 2013-14 to 2025-26 (the average of the two shares: 5.78%, against 6.12% for the hand-set table we started from). Every number is fitted at once, with the assisted rates fixed and the minimums from shot descriptions in place. Fitting on half the players and checking on the other half, the fit did best with nothing holding it near the hand-set table. We use one table for every season. Tables fitted for each season on that season and the ones before it predicted the next season no better (5.91% for windows of 3 seasons or more) and moved more from season to season (`scripts/analysis/fit_season_tables.py`, results in `docs/season_tables_fit.md`); league trends such as the drop in long twos still show up, because each player's own totals change. We refit the table each year once the regular season ends and rebuild every season with it.

What the estimate can't do: each distance gets one factor across all of a player's play types, so a player who takes most of his long twos catch-and-shoot also gets his isolations pushed out there. Dirk Nowitzki 2016-17, among the players the check scores worst: he made 3 long twos unassisted; the estimate gives him 16.

*How much the starting table matters (2025-26, `scripts/analysis/shot_zone_sensitivity.py`, results in `docs/shot_zone_sensitivity_results.md`).* We redid the estimate with 10 random tables (each two-point zone share times a random factor of typically ±30%, off-ball catch-and-shoot shares moved by up to ±0.15) and with a flat table (every play type but Open Rim and Putbacks starting from the same zone mix). With random tables, a median of 2-4% of a context's shots move to another zone (players with 100+ FGA in the context). The flat table moves 14% of Transition shots and 3-5% elsewhere.

*Tested and not used.* Placing each play type's twos by its 2P% (a play type with a higher 2P% keeps more shots in the zones he makes most often) did worse on an earlier version of the check: 9.1-11.1% of assisted makes misplaced, against 7.1% for the table. Fitting the table with only three groups of play types (assisted-type, the rest, and fast breaks; `scripts/analysis/fit_shot_zone_table.py`, results in `docs/shot_zone_table_fit.md`) couldn't tell tables apart: two runs put 32% and 41% of Roll and Pop twos at 0-3 ft. The rates by play type and kind of shot give the check enough to separate them.

**The /g, /36, /75, rORTG pattern** — applied to every metric group:

```python
per_game = raw_total / games
per_36   = (per_game * games) / (minutes / 36)
per_75   = (per_game * games) / (possessions / 75)
rORTG    = 100 * pc_total / plays_total
```

All gated by the corresponding "Has data?" flag — null if no data for that category. Playmaking (half-court plus transition passing) is gated on On-ball OR Transition. rORTG is also null when the player has fewer than 10 plays in that category (`MIN_PLAYS_RORTG`): his rPC there still counts plays he ran below expected, so with almost no plays rPC per 100 plays is meaningless. With 5-9 plays it spread five times as widely as with 100+ (SD 48 against 10) and reached -368, so it is shown from 10, the line where NBA.com lists a play type. rPC and every other column are still calculated for every player.

---

## Player explainer reports

`scripts/tools/player_explainer.py` writes a one-page report on how one player-season's relative points created add up. It's an offline tool: the daily run and the website don't use it. Run it with no arguments for a window with season type, season and player menus, or with `--season`, `--player` and, for the playoffs, `--season-type Playoffs`. `--data-root` reads the data from another clone (raw files aren't in git), and reports go to an `explainers` folder next to the data root.

The report reruns the season in memory from the staging and raw files with the functions in `build_season.py`, Phases 1 to 5, and works out each figure the way its text explains it:

- **On-ball scoring:** points + TOV_PENALTY × scoring turnovers over ISO, PNRBH, Post-Up and Misc.
- **On-ball playmaking:** Playmaking Pts over Playmaking Plays ex TOV, padded (Phase 3a), then the on-ball part: HC padded PPPA × est on-ball passing plays, plus TOV_PENALTY × on-ball bad passes. Connective passing is a row of the off-ball table.
- **On-ball baseline:** his on-ball plays × OB_NET_PPP, less the volume part (Phase 5), shown as the equal share E, his extra or missing plays due to his team environment ((1 − OB_VOLUME_SHARE) of the gap) and due to him, the value of the plays he displaced (OB_NET_PPP + the OB_VOLUME_CURVE value, at both ends and on average) and the league adjustment `c`.
- **Off ball, by play type:** baseline = expected plays × the play type's net average + extra plays due to his team environment × the same average + extra plays due to him × OB_NET_PPP (Phase 1b).
- **Transition:** scoring and padded playmaking points after the turnover charge, against (plays − extra plays due to him) × the transition net average + extra plays due to him × OB_NET_PPP (Phase 4).
- From XFG_FIRST_SEASON on, each baseline adds the shot quality from his passers.
- The on-ball and transition baselines add his share of padding's net gain across the league (`padding_adj`: the league's padded passing points less its actual ones, per passing play, times his passing plays).

A playoff report follows the playoff method (`docs/playoffs_plan.md`): playoff averages, the playoffs' turnover charge and the regular-season values the playoffs reuse. A Playoff adjustments paragraph names his opponents with his games against each and gives his opponent factor (their regular-season defence, weighted by his minutes, ÷ the league's). Each average then appears in the plan's two steps: the regular-season average × his opponent factor × a factor for the playoffs in general, plus the turnover charge on the playoffs' turnover rate (the opponent adjustment applies to points only). The general factor is worked out backward so the arithmetic lands on `build_season.py`'s value: the playoff average × `opp_scale` ÷ (the regular-season average × his factor). On ball it covers his on-ball play types and half-court passing together, play-weighted; the off-ball table shows each play type's regular-season PPP and its playoff adjusted PPP (after both steps and the turnover charge), with an On-ball PPP column for the extra plays credited to him, since each play type scales its on-ball part by its own `opp_scale`. Averages here are the pipeline's points per scoring play (Phase 1b, Phase 4 and the on-ball averages), so they differ from NBA.com's points per possession. Before XFG_FIRST_SEASON, the passing paragraph gives the padding target as his regular-season padded PPPA × his opponent factor × one factor for the playoffs in general.

Numbers in the text are rounded to whole points and plays, per-play values to 3 decimals and rPC to 1; the off-ball table shows points and plays to 1 decimal. Each report checks its figures against the season CSV row (Total, On-ball, Off-ball, Transition, Scoring and Playmaking rPC/g, Total Plays/g, Total creation usage and Total rORTG) and says at the top if they differ, for example when the staging files changed after the CSV was built.

## Computation Order

The on-ball averages create a cross-phase dependency: they need Phase 1 Scoring PTS/TOVs/Plays AND Phase 3's HC playmaking plays and points. But Phase 1's baselines need the on-ball averages. The solution is to split Phases 1 and 3:

```
 0.  bbref_positions.py — Basketball-Reference positions (raw ingest)
    nba_shot_chart.py — NBA.com shot chart, each shot's spot (raw ingest; 2013-14 to 2019-20, once)
    nba_tracking_shots.py — NBA.com league shot totals and each player's catch-and-shoot / pull-up / inside-10-ft shots (raw ingest)
    nba_shot_quality.py — NBA.com per-shot xFG with assisters (raw ingest; seasons from XFG_FIRST_SEASON on)
    nba_pbp_shots.py — NBA.com play-by-play shots and free throws by kind (raw ingest; feeds the play-type fill and the shot zones in staging)
    compute_pct_ast_pts.py — compute PCT_AST_PTS_IN_PA (runs after staging validation, before build_season.py)
 1.  Load raw data
 2.  Phase 1a:  Standard playtype scoring — partial
               (TOV Total, Scoring TOVs, Scoring Plays only; no xTOVs or PAB yet)
 3.  Phase 2:   Transition scoring + tab-level aggregates
 4.  Phase 3a:  Passing — padded PPPA + three-way split (passing_split.py)
               (from XFG_FIRST_SEASON on, after the passer/shooter split of shot quality)
 5.  Phase 3b:  Passing — points by kind of passing play
 6.  Compute OB_AVG_PPP, OB_TOV_RATE, OB_NET_PPP
 7.  On-ball passing PAB (against the on-ball average)
 8.  Expected plays for the off-ball play types, putbacks, transition and connective passing; connective passing PAB
 9.  Phase 1b:  Standard playtype scoring — completion (xTOVs, TOV penalty, baselines, PAB;
               shot quality from passers spread across play types, from XFG_FIRST_SEASON on)
10.  Phase 4:   Transition playmaking (volume-credit baseline)
11.  Phase 5:   On-ball volume part (inside Phase 6)
12.  Phase 6:   Assemble final output (box-score stats and shot zones by context: shot_zones.py)
```

## Validation

Compare Python output to a known-good Google Sheets export for the same season:

- Phase 1: PAB per playtype per player
- Phase 3: on-ball and connective passing PAB per player
- Phase 4: Transition Relative relative points created, and Checksum ≈ 0 for all players
- Phase 6: Final CSV row/column counts and spot-check values against existing season file
