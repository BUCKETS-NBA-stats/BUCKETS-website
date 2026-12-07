# Baseline refinement plan — 2026-12-03

Implements the decisions in `2026-12-02_direction_notes.md`, section 5. Read that first. This doc covers the order of work, what each step produces, and the decision gates between steps.

## Goal

Every play type uses one formula:

`baseline(v) = (1 − s(v)) · B_team + s(v) · B_alt`

| Play types (slug) | B_team | B_alt | s(v) |
|---|---|---|---|
| On-ball: `iso`, `prballhandler`, `postup`, `misc` | — | `CTG_HC_PPP` + floor raising | 1. **Unchanged.** |
| Off-ball: `spotup`, `offscreen`, `handoff`, `prrollman`, `cut` | play type's league average (no floor) | `CTG_HC_PPP` | sliding curve per play type |
| Putbacks: `offrebound` | putback league average | `CTG_HC_PPP` | sliding curve (own fit) |
| Transition | `TR_AVG_PPP` | `CTG_HC_PPP` | sliding curve (replaces step rule) |

- **v** = the player's volume in the play type per 100 possessions, relative to the volume expected for their **position index** (lineup-based, 1.0 = pure PG to 5.0 = pure C).
- **s(v)** = share of each incremental possession at volume v that the player created. Rises gradually, and may top out below 1.
- The step rule (s = 0 up to expected, 1 above) is a test reference only, never the shipped method.

## Dependencies

```
1. Play-type avg vs HC audit ──────────────┐
2. Position index source ── 3. Expected ───┴── 4. Range test ── 5. Player share of volume ── 6. Pipeline change
   volume by position
7. Playmaking (independent)
8. Baseline averages and turnover rates ── 9. On-ball volume rebuild ── 10. Double counting
11. Small fixes (independent)
12. Later
```

Steps 1, 2 and 7 can run in parallel.

## Conventions for the new scripts

- Analysis scripts go in `scripts/analysis/` and are read-only: they never modify `build_season.py`, `config.py` or `calculation_spec.md`. Follow `update_floor_raising_regression.py`: results go to a `docs/*_results.md` file, figures to `scripts/analysis/<name>_figures/`.
- Per-play-type numbers aren't in the season CSVs (those only have Partner/Space/Crash category totals). Analysis scripts recompute them by importing `scripts.calculate.build_season as bs` and calling the phase functions on the staging parquet, as `scripts/diagnostics/playmaking_trace.py` does. Don't duplicate the formulas.
- Ingest scripts follow the existing pipeline conventions: `--season` / `--season-type` args, atomic `.tmp` + `os.replace` writes, a report JSON in `reports/`, `[OK]`/`[WARN]`/`[INFO]` console tags.
- Seasons: 2013-14 through 2025-26, regular season. Treat 2025-26 as in progress (exclude it from fits; include it in impact checks).

---

## Step 1 — Play-type average vs half-court audit

**Why:** confirms that the floor binds for on-ball (expected) and shows which off-ball play types lose the floor under the new rule.

**Script:** `scripts/analysis/playtype_baseline_audit.py`

**Method:** for each season, run `phase1a_playtype` / `phase1b_playtype` for all 10 slugs and `phase2_transition`. Collect `tab_avg_scoring_ppp` per slug, `TR_AVG_PPP`, and the season's `CTG_HC_PPP` from `build_config`.

**Output:** `docs/playtype_baseline_audit_results.md`. Tables: seasons × play types, showing average, gap to half-court PPP, and whether the floor binds. Plus total scoring plays per play type, so we can see how much volume each change touches.

**Done when:** we have the list of play types where the floor binds today, by season.

**Effort:** small.

**Status: done 2026-12-03.** Results in `docs/playtype_baseline_audit_results.md`. The floor never binds for off-ball play types; it binds materially only for Misc. ISO and PnR BH average about half court. Pooled gaps above half court, which set how much each play type's credit curve can matter: Open Rim +0.36, Putbacks +0.19, Roll and Pop +0.18, Transition +0.18, Spot-Up +0.10, Off-Screen +0.07, Handoff +0.03.

---

## Step 2 — Position index source

**Why:** expected volume is defined by position. A lineup-based 1–5 index is the requirement.

**Check in order, stopping at the first that works:**
1. Cleaning the Glass (already scraped; has position groups, but derivation and granularity are unknown)
2. bball-index (note: we planned to drop this dependency)
3. PBPStats (has lineups, probably no position estimate)
4. Hoops Junkie (ask Glenn; has lineups)
5. Basketball-Reference play-by-play position estimate (% of minutes at PG–C, collapsed to 1–5)
6. Build our own from lineup data: rank each lineup's five players by height, then take the minutes-weighted average rank. Last resort; a big lift.

**For each source, record:**
- Is there a continuous 1–5 number, or only categories?
- How is it derived (lineups and physical size = good; the player's own stats or play-type mix = bad, because it absorbs player-created volume)?
- Which seasons does it cover (need 2013-14 onward)?
- How do we get it (API, scrape, terms of use, login)?
- How does it join (PLAYER_ID, or by name through `player_aliases.csv` with a new `source`)?

**Output:** a short source comparison in `docs/position_index_sources.md`, then **decision with the user**.

**After the decision:** an ingest script `scripts/ingest/<source>_position.py` → raw parquet → merged into staging with prefix `pos__` → historical backfill for all 13 seasons via `scripts/local/batch_build_historical.py`. QA check: coverage of players with Poss ≥ 600 is at least 95%.

**Effort:** small to research. The ingest is medium for sources 1–5 and large for source 6.

**Status: ingest built and backfilled 2026-12-03.** Basketball-Reference chosen. `scripts/ingest/bbref_positions.py` wrote `bbref_positions.parquet` for all 13 seasons at 100% PLAYER_ID match (99.5% for 2025-26). Its per-team rows also identify mid-season trades for step 5. Not yet merged into staging or the daily run (step 6). The index reflects ball-handling role as well as size; see `docs/position_index_sources.md`.

---

## Step 3 — Expected volume by position

**Why:** defines the point where volume goes from "natural for this role" to "above expected."

**Script:** `scripts/analysis/expected_volume_by_position.py`

**Method:**
- For each in-scope play type (5 off-ball + putbacks + transition), compute player volume per 100 possessions: scoring plays / `pbp__OffPoss` × 100. For transition, use total plays, consistent with how its baseline is applied today.
- Fit expected volume as a smooth function of position index (low-order polynomial or LOESS), weighted by possessions, with Poss ≥ 600. Pool across seasons, but scale by each season's league rate for that play type, because the play-type mix has shifted over time (e.g. spot-up volume has grown).
- Transition: also test whether team transition frequency explains a meaningful share of the remaining variation. If it does, add a team-style term.

**Output:** `docs/expected_volume_results.md`, with a figure per play type showing volume against position index and the fitted curve. Coefficients stay in the results doc until step 6.

**Sanity check:** spot-ups should peak around 2–3 and fall toward 5. Cuts, roll/pop and putbacks should rise toward 5.

**Effort:** medium.

**Status: done 2026-12-03.** Results in `docs/expected_volume_results.md`, using all 13 seasons (2025-26 is complete: max GP 82). Curves have the expected shapes: spot-ups peak near 3.25 and drop at 5; off-screens and handoffs peak around 2; roll/pop, cuts and putbacks rise steeply toward 5; transition falls from 1 to 5. Position explains a lot of the variation for roll/pop (R² 0.71), putbacks (0.58) and cuts (0.54), and much less for spot-ups (0.29) and off-screens (0.16). That fits the thesis: off-screen volume is the most player-driven (Klay Thompson, JJ Redick, Curry lead the above-expected list).
- **Team-style term: not needed.** Adding the team's own rate barely improves the fit for any play type, including transition (R² 0.34 → 0.35). Decision from the notes (transition may need a team adjustment) resolved: no.
- **Shape drift over time:** off-screen, handoff and roll/pop curves differ between 2013-19 and 2019-26 by up to 0.34–0.51 in ratio. Consider fitting those three on a rolling window of seasons in step 6 rather than pooling all 13.
- **Clip in implementation:** the cubic fits approach zero at the extremes for roll/pop (PG end) and handoffs (C end). Floor expected volume at a small positive value.
- Found along the way: today's transition threshold `TR_AVG_PLAYS` is an unweighted mean of *scoring* plays per 100, but it's compared with *scoring + playmaking* plays per 100. The threshold is too low for a like-for-like comparison. The new method replaces it.

---

## Step 4 — Range test (no volume credit vs full credit)

**Why:** measures the most a credit curve could change results for each play type, before fitting any curve.

**Script:** `scripts/analysis/baseline_bounds_test.py`

**Method:** for each player, play type and season, the change in Points Created between two baselines is:

`ΔPC = (B_current − B_variant) × plays`

so variants don't require changing the pipeline. Add ΔPC to the current Total PC, then compare. Variants:

| Variant | Rule |
|---|---|
| A. Current | as shipped |
| B. No floor, s = 0 | baseline = play type's own average for all plays. For off-ball play types this equals A (step 1: the floor never binds there); it differs only for Putbacks. |
| C. Step above expected | plays up to expected: own average; plays above: `CTG_HC_PPP` |

B is the low end and C the high end. For putbacks, A is effectively s = 1 everywhere, so all three differ. For transition, the current rule is already a step at league-average volume, so C changes only the threshold (position-expected instead of league average).

**Metrics, per play type and overall, Poss ≥ 600.** Absolute values come first; the user cares about the PC numbers themselves, not just rankings.

*Absolute (PC/75 and PC/g):*
- Distribution of the change between variants: mean, median, 90th percentile and maximum absolute change
- League-total shift per play type: does the variant move PC up or down for the league as a whole, and by how much
- Change by position-index band (guards / wings / bigs), to see who systematically gains or loses
- The 15 biggest movers up and down, showing before and after values, for an eyeball check (bigs' putback numbers first)

*Relative:*
- Spearman rank correlation between B and C, and between A and C
- Top-50 churn: how many players move more than 5 spots
- Year-over-year stability: correlation of each variant with itself in the next season (the method used for PADDING_VOLUME)

**Output:** `docs/baseline_bounds_results.md`.

**Decision (no preset cutoff):** review the results with the user, play type by play type. Where the gap between B and C is material in absolute PC or in rankings, fit a curve in step 5. Otherwise the play type gets a simple rule (still the formula, with a flat s chosen from step 5's pooled estimate).

**Effort:** medium. Depends on steps 1 and 3.

**Status: done 2026-12-03.** Results in `docs/baseline_bounds_results.md`. The pipeline rerun matches the shipped CSVs exactly. Added variant D (step at league-average volume, no position) to separate the effect of position from the effect of the step. For scale, the spread of Total PC/75 among qualified players is SD 1.97.
- **The credit curve itself (B → C) matters little for any single play type.** Mean |Δ| PC/75: cut 0.10, transition 0.08, spot-up 0.06, putbacks 0.04, roll/pop 0.04, off-screen 0.015, handoff 0.006. Rankings barely move (Spearman ≥ 0.994 for each). All seven together: mean 0.33 PC/75, 22% of qualified players move ≥ 0.5, league +2.25 points per 100 team possessions, about 9 of the top 50 move more than 5 places.
- **The big changes come from putting putbacks and transition on the formula at all.** Today's numbers sit outside the B–C bracket for both. Putbacks A → C: −0.77 per 100 team possessions, bigs −0.25 PC/75. Transition A → C: −1.10, guards −0.31 PC/75, and −0.88 of that is just fixing the `TR_AVG_PLAYS` threshold (A → D).
- **Position matters for bigs.** C vs D (position-expected vs league-average step): bigs −0.47 PC/75 across the seven play types, mostly cuts, roll/pop and putbacks.
- **Year-over-year stability doesn't separate the variants** (r 0.70–0.72 for all four).
- Found along the way: NBA.com's play-type endpoint omits about 130 players per season entirely, including 175 qualified player-seasons (e.g. Tristan Thompson 2024-25, 675 possessions). They ship with a blank Total PC today. Pre-existing; separate from this plan.

---

## Step 5 — Measure the player's share of volume

**Why:** turns "how much of this volume is the player's" into a curve for each play type.

**Scope:** all seven play types. The focus is outliers, judged by the largest absolute change, which is material for every play type.

**Script:** `scripts/analysis/credit_curve_fit.py`

**Definitions** (per player, play type and period; a period is a season or a stint):
- `y` = volume per 100 possessions ÷ league rate (1.0 = league-average load); `e` = expected y at the player's position index (step 3); **`x = y − e`**, the excess, negative below expected.
- s(x) is defined over the **whole volume range**, not just above expected. It may be above 0 below expected and may top out below 1:
  `s(x) = lo + (hi − lo) / (1 + exp(−(x − m)/w))`, with 0 ≤ lo ≤ hi ≤ 1 and the midpoint m and steepness w free.
- The idea: true excess = player part + team part. Stayers keep both; movers keep only the player part (a new team resets the team part). At volume x, the movers' slope of next-period volume on this-period volume, divided by the stayers' slope, is s(x).

**Pairs:**
- **Between-season:** consecutive seasons, Poss ≥ 600 both seasons, no mid-season trade in either. **Stayers** = same team; **movers** = different team. Mid-season trades come from the Basketball-Reference per-team rows.
- **In-season movers:** traded players with two stints of 300+ minutes, comparing stint 1 with stint 2. Play types come from the per-team NBA.com rows. Stint possessions = season `pbp__OffPoss` × stint minutes share. Stint position index comes from the Basketball-Reference per-team rows. No offseason separates the stints, so they give a second, independent estimate. Caveat: there is no in-season stayer group (NBA.com play types can't be split by date), so this assumes a player's volume would otherwise hold steady within a season apart from noise.
- **Universe:** 793 players, 3,817 player-seasons, 2,861 between-season pairs, 355 in-season pairs. Typical player 25 mpg and 65 games; the universe covers 78% of league possessions. Just below the cut are mostly deep-bench seasons and injury-shortened seasons. Low-possession seasons get little weight in the fits anyway. The biggest exclusion is mid-season trades: 925 pairs where both seasons clear 600 possessions.
- NBA.com omits player-team-play-type rows with fewer than 10 possessions, so a missing row means "under 10", not zero. Matters mostly for stints.
- Transition volume uses scoring plays here, because playmaking plays can't be split by stint. Step 6 must apply the curve on the same basis, or check the difference.

**Noise model** (shared by all three methods): play counts are Poisson with an overdispersion factor φ. Sampling variance of y is `σ² = φ · e · 100 / (L · P)`. True spread around expected is `τ² = α · e²`. Both come from one no-intercept regression across player-seasons: `(y − e)² = α · e² + φ · 100e/(L·P)`.

**Three methods, triangulated:**
1. **Covariance ratio (one number per play type).** Noise is independent between periods, so `Cov(x₁, x₂)` carries no noise. Assuming movers and stayers share the same underlying distribution, the average player share = Cov(movers) / Cov(stayers). In-season movers: Cov(stint 1, stint 2) / (Var(x₁) − sampling noise). This is a check on the curves' averages.
2. **Per-player noise correction + regression.** Shrink the first-period excess toward expected, `x̂₁ = λ·x₁` with `λ = τ²/(τ² + σ²)`, then fit by weighted nonlinear least squares:
   `x₂ = c(g) + F(g)(x̂₁) + Δt·(β₁(age − 27) + β₂(age − 27)²) + ε`.
   Stayers `F = G(x) = b₁x + b₂x² + b₃x³`. Between-season movers `F = ∫₀ˣ s(u)G′(u)du`. In-season movers `F = ∫₀ˣ s(u)du`. Weights `1/(σ₂² + ω²)`, iterated.
3. **Simulation matching (distributional approach).** Simulate every real pair with its actual possessions from a generative model:
   - true y₁ is Gamma (skewed), with mean e and CV κ
   - player part `S(x) = ∫₀ˣ s`; team part = x − S(x)
   - stayers drift by ρ; movers keep ρ·S(x) and draw a new team part
   - in-season movers have no drift
   - Poisson-type noise, plus the 10-possession cutoff
   Group simulated and real data identically by period-1 x, separately for stayers, between-season movers and in-season movers. Choose parameters so the simulated average and spread of period-2 x match the real ones. Robustness: lognormal instead of Gamma.

**Checks:**
- **Recovery test:** build a simulated league with a known s curve and our players' real possession counts, then confirm methods 2 and 3 recover it.
- **Same-population assumption:** compare movers' and stayers' noise-adjusted period-1 mean and spread.
- **Robustness:** drop movers whose position index shifts by more than 0.5; fit in-season and between-season movers separately.
- **Uncertainty:** resample players and refit (100+ times). Report each play type's top outliers with their PC change under the fitted curve and a 90% range.
- **Validation:** movers' Total PC year-over-year stability under the fitted curves vs variants A–D.
- Known bias: teams acquire players for what they do, so movers look somewhat more persistent and shares run a little high.

**Output:** `docs/credit_curve_results.md`, with each play type's curve from both methods, the covariance-ratio check, coefficients and figures.

**Effort:** large. Depends on step 4.

**Status: done 2026-12-04.** Results in `docs/credit_curve_results.md`; figure in `scripts/analysis/credit_curve_figures/credit_curves.png`.

**The player's share doesn't change with volume.** For every play type, a curve fits no better than one share that is the same at every volume (method 2 AIC gain −6 to −2). The recovery test shows method 2 would catch a real rise (AIC gain +60 to +109 for putbacks and off-screen, +7 to +8 for transition). It sometimes reports a false rise when there isn't one (+7.4 on putbacks), so the negative gains here mean something.

| Play type | Player's share (method 2) | Range across methods |
|---|---|---|
| Putbacks | 0.90 | 0.89–0.96 |
| Transition | 0.80 | 0.78–0.97 |
| Spot-Up | 0.79 | 0.75–0.83 |
| Open Rim (cut) | 0.75 | 0.75–0.91 |
| Off-Screen | 0.65 | 0.63–0.82 |
| Handoff | 0.57 | 0.45–0.79 |
| Roll and Pop | 0.53 | 0.41–0.77 |

Missing play-type rows are handled as described under "Missing play-type rows" below.

- The ordering holds across methods. Players traded mid-season give lower shares than players who moved between seasons in every play type except putbacks, and the distribution method gives the highest.
- Movers and stayers look like the same population: their first-season averages agree within 0.1 and their spreads within about 15%.
- Method 3 is unreliable as an estimate. Its main fits sit at or above the top of its own resampled range for cut (1.00 vs 0.73–0.92), off-screen and handoff, and in the recovery test it missed transition's planted rise. It's used only as a cross-check.
- Year-over-year stability doesn't pick a winner between versions (movers' r 0.57–0.62 for all of them).

**Formula.** Zero PC = what the possessions would have been worth anyway. Each play earns the player's share of how much better the play type is than a half-court possession, compared with the volume expected for his position, so expected volume at average efficiency gets 0. Per play type:

- PC = n·(p − b), with baseline b = avg − s·(avg − HC)·(n − E)/n.
  - n = his plays, p = his points per play, avg = the play type's league average, HC = a league half-court possession, s = his share, E = expected plays for his position.
  - Same thing written another way: PC = n·(p − avg) + s·(n − E)·(avg − HC).
  - s·(avg − HC) is the credit per extra play: each play above expected earns it, each play below costs it.
  - At expected volume the baseline is the play-type average. Above expected it falls toward (1 − s)·avg + s·HC. Below expected it rises above avg.
  - With zero plays, PC = −s·(avg − HC)·E.
- Compared with the alternatives in `docs/volume_credit_options_results.md` (`scripts/analysis/volume_credit_options.py`):
  - **Expected for his position, not league-average volume.** League-average volume would cost guards for not running big-man plays and bigs for not running transition (guards −0.65 PC/75 vs bigs −0.13, worst for Westbrook and Wall) and gives the lowest year-over-year stability of any version (movers' r 0.567). Expected for his position moves positions evenly (−0.45 / −0.35 / −0.41).
  - Above expected it gives the same numbers as option (i), credit only above expected. Below expected it adds a deduction. The biggest losers are centers who don't roll, cut or space (Mitchell Robinson 2023-24, Bogut 2016-17, Dedmon 2014-15: about −0.8 PC/75 beyond the league-wide drop).
  - The volume part adds to zero over the league, so each play type's league total is just its efficiency part. That's −2.73 per 100 team possessions vs current, all from putbacks and transition, or −0.42 PC/75 per player on average.
  - Expected plays are scaled down by how much of the player's possessions the play-type data actually records, so players with partial data (7% of qualified player-seasons under 0.8, mostly mid-season trades) don't lose credit for plays the data never recorded.
- **Worked examples:** `docs/volume_credit_examples.md` (2024-25, five players per play type, the formula filled in).

**Sense checks:** `docs/volume_credit_checks.md` (`scripts/analysis/volume_credit_checks.py`).
- **Low volume.** The per-play baseline gets extreme below expected volume (cuts: median 1.72 under half of expected, max 3.24), but PC stays reasonable because the deduction is the credit per extra play × the missing plays, which can't exceed credit per extra play × E.
  - The worst total deduction across the seven play types is about −1.0 PC/75, mostly for bigs who don't finish around the rim (Sacre, Udoh, Perkins, Hibbert).
  - The volume part persists year to year (movers r 0.59, stayers 0.73), so it reflects a player's role rather than noise.
  - Not captured: the spacing value stretch bigs (Frye, Lopez, Nowitzki) create for teammates.
- **Volume credited per off-ball group, as an alternative to per play type.** Shares fitted on group volume are a little higher than the members' average (space 0.80 vs 0.76, partner 0.56 vs 0.54, crash 0.85 vs 0.81), so the team partly decides the split within a group. It barely changes PC (mean |Δ| 0.05 PC/75, max 0.33). `credit_curve_data.py` builds the group volumes (`GROUPS`, `ALL_KEYS`); fits in `credit_curve_cache/fit_results_{space,partner,crash}.pkl`.

**Reporting by group.** Each play type keeps its own baseline; each off-ball group (space, partner, crash, and all three together) adds up its members and reports the baseline that implies. Transition is separate, not part of off-ball. Results in `docs/volume_credit_groups.md` (`scripts/analysis/volume_credit_groups.py`).
- Group baseline: b_G = Σ n_k·b_k / N_G = avg_G − Σ c_k·(n_k − E_k) / N_G, where avg_G is the league average for the plays he ran and c_k each play type's credit per extra play. It's defined even when a play type has zero plays.
- Adding play types together evens out low volume. **All off-ball:** 2% of qualified player-seasons are under half of expected (37% of individual play-type rows are), the highest baseline is 1.74, and the median baseline sits within +0.12 / −0.04 of avg_G. **Crash (cut + putbacks)** stays the extreme group: 25% under half of expected, highest baseline 4.00.

**Missing play-type rows.** NBA.com sometimes has no row for a play type a regular player clearly ran, e.g. 2023-24 has no spot-up row for Mikal Bridges and no transition row for Lillard. The formula would count that as zero plays and deduct for plays he ran. NBA.com also drops rows under 10 possessions on purpose, and those are real low volume.
- **Rule:** a missing row counts as zero plays, except when both hold, in which case it's treated as unknown (no expected plays, so no deduction, and left out of the share fits):
  - he was expected to run 20 or more of those plays, and
  - his unrecorded possessions are at least that many. Unrecorded = possessions he used (FGA + 0.44 FTA + TOV, NBA.com box score) minus the possessions in his 11 play-type rows. If the plays really happened, they left a hole of about that size.
- Traded players: the box score is season totals only, so used possessions are split across stints by minutes and compared with that team's play-type rows.
- Qualified player-season play types treated as unknown: 42–79 a season in 2013-14 to 2022-23, 255 in 2023-24, 108 in 2024-25, 154 in 2025-26.
- Implemented in `credit_curve_data.py` (share fits) and `volume_credit_options.py` (the formula). Step 6 needs the same rule.
- Where the holes come from (staging matches NBA.com's raw file, so it isn't our pipeline):
  - 2023-24: gaps in NBA.com's own data, seen before. Re-pulling won't help unless NBA.com has fixed them.
  - Traded players since 2023-24: NBA.com often has no rows for one of their teams (median traded player missing 25–38% of used possessions, vs about 9% in 2022-23).
  - 2025-26: the play-type data was pulled a few games before the season ended (79 games in prod, 77 in dev, vs 82 in the box score), so the typical player is missing about 7%. A re-pull now the season is over would probably fix it. Pulls also differ: Westbrook had 867 play-type possessions in dev's April 8 pull and 581 in prod's April 12 pull.

---

## Step 6 — Pipeline change

**Changes:**
- `scripts/calculate/config.py`: the player's share for each play type (`VOLUME_SHARE`), the expected-volume cubic by position (`EXP_VOLUME_COEFS`), and the missing-row and coverage settings.
- `scripts/calculate/volume_baseline.py` (new): loads the Basketball-Reference position index and computes each player's expected plays: position, coverage, rescaling so the league totals match, and the missing-row rule.
- `scripts/calculate/build_season.py`:
  - Off-ball play types and putbacks: per-player baseline in `phase1b_playtype` from the share and expected plays. Players with a missing row that counts as zero plays get a zero-play row carrying the deduction. On-ball play types keep `max(CTG_HC_PPP, tab_avg)`.
  - Transition: `phase4_transition` uses the same formula on scoring + playmaking plays. Zero-play rows put their deduction in the scoring part.
  - Phase 1b now runs after phase 3b, because transition expected plays need phase 3b's playmaking plays.
  - "Has data?" flags: individual play types count real NBA.com rows only; off-ball categories and transition also count zero-play rows, so a missing row shows as zero plays with the deduction.
  - Requires `assets/data/raw/{season}/{type}/bbref_positions.parquet`. Players without a position index get league-average expected volume, with a warning when any qualified player is affected (none in 2013-14 to 2026-27).
- `scripts/local/update.ps1` and `batch_build_historical.py`: run `scripts/ingest/bbref_positions.py` (one Basketball-Reference request per season) before staging.
- `docs/calculation_spec.md`: the formula, constants, expected plays, missing rows, and the two questions the baselines answer (situation difficulty and opportunity cost).
- `tests/test_end_to_end.py`:
  - New checks: shares in [0, 1]; every qualified player has a position index; expected plays add up to actual plays; each off-ball group's PC matches the formula computed independently.
  - The category rORTG range check is widened to ±60, since baselines now rise for players below expected volume.

**Status: done 2026-12-04.**
- All 14 seasons (2013-14 to 2026-27) rebuilt in dev from the raw data on disk, without re-ingesting. Tests: 1478/1478 pass.
- Checked against the step 5 analysis for 2024-25: each player's group PC matches within 0.002 points per season.
- Before/after report: `docs/volume_credit_before_after.md` (`scripts/analysis/volume_credit_before_after.py`).
  - League totals: crash about −0.9 and transition about −1.7 per 100 team possessions; space and partner net to zero.
  - Qualified players' Total PC/75: mean change 0.42, largest −1.50 (Mitchell Robinson 2023-24).
- To ship, commit these files along with the code changes, since they're new and not yet tracked: `scripts/ingest/bbref_positions.py`, `mappings/bbref_overrides.csv`, `scripts/calculate/volume_baseline.py`.

---

## Step 7 — Playmaking (independent)

- **7a. Leaders and laggards.** Playmaking PC/75 top 25 and bottom 25 for 2024-25 and 2025-26 (Poss ≥ 600), with playmaking plays, padded PPPA and % playmaking: `docs/playmaking_leaders.md` (`scripts/analysis/playmaking_leaders.py`).
  - Half-court Playmaking PC multiplies HC padded PPPA (points per playmaking play, turnovers counted as plays worth nothing) by all half-court playmaking plays. Each bad-pass turnover costs the baseline play it replaced plus the turnover penalty. All seasons rebuilt.
- **7b. Shot-probability endpoint check.** `docs/xfg_endpoint_findings.md`. NBA.com has per-shot xFG with game and event IDs from 2025-26 on. The assister is known on made shots only (play-by-play); there is no per-shot dribble count.
- **7c. Shot-quality padding.** From 2025-26 on, padded PPPA uses 600 plays at each passer's shot-quality estimate (points on his assisted makes ÷ the sum of 1/xFG) instead of 400 plays at the league average. Earlier seasons keep 400 plays at the league average.
  - Test: `docs/xfg_prior_test.md` (`scripts/analysis/xfg_prior_test.py`). 600 is the least padding whose year-over-year RMSE is within 0.3% of the best, the same rule used for PADDING_VOLUME. One season pair (2025-26 → 2026-27 to date); rerun at the end of 2026-27.
  - Lists under both methods: `docs/xfg_playmaking_compare.md`.
  - Pipeline: `scripts/ingest/nba_shot_quality.py` (daily, cached per game), `scripts/calculate/shot_quality.py`, Phase 3a in `build_season.py`; tests 2x–2z.

## Step 8 — Baseline averages and turnover rates

**Why:** bring the code in line with `docs/methodology_explainer.md` (section 2.2; section 3, items C and D). Every piece moves the league total, so we make them together.

**Changes in `build_season.py`:**
- **One basis everywhere.** We compute every average and turnover rate per scoring or passing play, with each player's bad passes counted as passing plays (his own PBPStats split), and compare values after the turnover charge.
- **On-ball baseline.** Every on-ball scoring and passing play gets the league average across all on-ball plays (2024-25: 1.020 points, 11.9% turnovers, 0.983 after the charge). This replaces `max(CTG_HC_PPP, tab_avg)` for scoring and `HC_PPP_w_tov_penalty` for passing.
- **On-ball expected turnovers.** We use the rate across all on-ball plays (11.9%) for scoring and passing alike. Today's `lg_avg_onball_tov_rate` (8.9%) leaves out misc plays, and for passing it subtracts all of a player's transition turnovers from his bad passes instead of only his transition bad passes (11,136 passing turnovers in the rate against 13,835 charged in 2024-25).
- **Off-ball and putback expected turnovers.** We use the play type's own league rate per scoring play (spot-up 2.6%), instead of 8.9% of all possessions.
- **Transition.** We compute the average and the turnover rate over scoring plus passing plays (2024-25: 1.210 points, 8.3% turnovers, 1.184 after the charge), instead of per possession with bad passes left in (1.131, 11.9%), and expect turnovers on both scoring and passing plays. Today transition nets about +2.2 points per team game.
- **Volume credit** (off-ball, putbacks, transition): share × (play-type average − on-ball average), both after the turnover charge, instead of share × (average before turnovers − `CTG_HC_PPP`). Extra plays due to the player expect turnovers at the on-ball rate.
- After this, we use `CTG_HC_PPP` only in `TR_PPP_RATIO`, to estimate transition passing quality.

**Also:** update `docs/calculation_spec.md`; add tests that league PC nets to zero for on-ball (before the volume part), each off-ball play type, putbacks and transition; write a before/after report; update the explainer's transition numbers (example and table row) to the new transition average.

**Done when:** each category nets to zero across the league, tests pass, and we've reviewed the before/after report.

**Effort:** medium.

**Status: done 2026-12-06.**
- `build_season.py`: new `onball_averages` and `hc_playmaking_pab`; `phase3b_passing` no longer computes PAB; `phase1b_playtype` and `phase4_transition` take the on-ball averages; `phase3a_passing` no longer computes `lg_avg_onball_tov_rate` or `HC_PPP_w_tov_penalty`. `scripts/build_regression_data.py` updated to match.
- All 14 seasons rebuilt from the raw data on disk. Tests: 1482/1482 pass, including new check 2za (each category nets to zero in every season; on-ball within ±0.25 points per team game for padding).
- Before/after report: `docs/baseline_averages_before_after.md` (`scripts/analysis/baseline_averages_before_after.py`). League Total PC goes from +0.8 to +5.2 points per team game to about zero. Qualified players' Total PC/75 drops 0.77 on average in 2024-25, most for heavy on-ball players (Trae Young −1.72); rank correlation 0.989.
- Older analysis scripts in `scripts/analysis/` and `scripts/diagnostics/` that call the changed phase functions no longer run as written. The per-phase tests in `tests/test_phase*.py` already failed before this change (they don't set `PCT_AST_PTS_IN_PA`).

---

## Step 9 — On-ball volume rebuild

**Why:** the explainer's on-ball method (section 2.2; section 3, items A, B, E, K, L and M). Today we add a quadratic in on-ball plays per game as its own Floor raising column, centred at the unweighted mean of qualified players, and apply the per-game coefficients to per-36 and per-75 volume as well.

**Analysis:**
- The value of displaced plays as a function of a player's on-ball plays per 75 possessions, with luck removed from the efficiency ranking.
- The fraction of on-ball volume above or below the equal share that is due to the player, by comparing players who change teams with players who stay, as in step 5.

**Pipeline:**
- Expected on-ball plays: the equal share, the league's on-ball plays per 75 player possessions (11.3 in 2024-25).
- The baseline as the explainer describes it, inside on-ball PC, spread across on-ball scoring and passing plays.
- The missing-row rule (appendix of the explainer) for on-ball too.
- Remove phase 5 and the Floor raising columns, on the site as well.
- In the explainer, replace the illustrative numbers and delete the two notes after the on-ball method bullets (the Floor raising PC note and the note that the numbers are illustrative).

**Depends on:** step 8, which sets the on-ball average.

**Effort:** large.

**Status: done 2026-12-06.** Analysis in `docs/onball_volume_results.md` (`scripts/analysis/onball_volume_analysis.py`); before/after in `docs/onball_volume_before_after.md` (`scripts/analysis/onball_volume_before_after.py`).
- Luck removal: real spread in on-ball net value per play around the average for a player's volume (efficiency rises with volume) is wider among low-usage players: SD 0.064 at 3 plays per 75, 0.053 at the equal share, 0.039 from 20 up, measured from the same player's gaps in consecutive seasons. Single-play noise 1.25 points. We take a player's gap over this season and up to two earlier seasons, weighted by plays, with the season before counting 0.7 and the one before that 0.5. On held-out season pairs, we predict the next season's gap better this way than from one season alone (typical miss per play 0.063 vs 0.065; 0.041 vs 0.044 at 1,500+ plays), and as well as with any other number of seasons (1 to 5) or weights we tried. With one season we underrated players with a consistent record (800+ plays, above the average for their volume two seasons running: next season +0.040; we predicted +0.033 from one season, +0.041 from three), and with three we keep a little more spread between players. We still underrate the very best: Jokić's next-season gap averages +0.106, and we predict +0.073.
- Displaced plays: every player on the floor is an option, so player-seasons count by possessions, not plays. 2024-25 scale: the 5th play per 75 of a team's on-ball load is worth 0.90, the 11th 0.93, the 20th 0.95, the 30th 0.97; the curve reaches the on-ball average (0.98) around the 37th of 57.
- Fraction due to the player: 0.93 (slope ratio, movers vs stayers; covariance ratio 0.73).
- The volume part shrinks from today's ±2 per 75 to about −0.7 to +0.6. Most of that comes from the units and construction of today's curve, not luck removal. Total PC/75 SD 1.98 → 1.68; rank correlation 0.943.
- Centring: extra and missing plays balance across the league, but the curve rises, so each extra play earns less credit than each missing play costs (−0.53 points per 100 team possessions before centring). Every player gets the same amount per possession so the volume part nets to zero each season: +0.08 per 75 (+0.07 to +0.09 across seasons), computed over all players, including those with no on-ball plays.
- Equal share for 2024-25 is now 11.45 per 75 (11.3 before the step 11 fix).
- Pipeline: `scripts/calculate/onball_volume.py`, called from `phase6_assemble`; config `OB_VOLUME_CURVE` and `OB_VOLUME_SHARE` replace the Floor raising coefficients. The volume part is computed per 75, centred over the players who get one, turned into season totals, and added to On-ball PC, split between on-ball scoring and playmaking by his share of on-ball plays. Phase 5 and its test are gone.
- Missing rows: everyone with possessions who appears in a category gets a volume part. No on-ball scoring row counts as zero plays, unless the off-ball data-gap test flags it (expected on-ball scoring plays and unrecorded possessions both 20 or more): 22 to 63 players a season, mostly players with no play-type rows at all. Players without pbpstats possessions (under about 160 minutes) get none.
- Columns: 151 → 139. Total PC/g, /36, /75 now include the volume part; the Floor raising, "(ex. floor raising)" and "(floor raising adj.)" columns are gone. The site's leaders, league, player and team pages read the new columns and drop the Floor component. The 2025 playoffs page reads its own static CSV and is unchanged.
- Rebuilt all 14 seasons and the master. Qualified players' Total PC/75 SD falls from 1.83–2.19 to 1.50–1.84 by season; rank correlation with before 0.936–0.971. Tests 1425/1425 pass.
- Analysis scripts that read the Floor raising columns (`onball_volume_analysis.py`, `onball_volume_steps.py`, `onball_volume_before_after.py` and older ones) need the pre-step-9 season CSVs to rerun. `tests/test_phase6.py` and `scripts/diagnostics/playmaking_trace.py` still call phase 5; like the other per-phase tests, they already didn't run.
- Explainer: section 2.2 has the real numbers (Trae Young and Derrick Jones Jr. examples) and no notes; section 3 drops the resolved items (old E, K, L, M) and reletters the rest (old F–J are now E–I).

---

## Step 10 — Double counting

Sum player PC by team and compare with each team's points above baseline (explainer, section 3, item E). After steps 8 and 9, since both move the league totals.

**Status: done 2026-12-06** (`docs/team_pc_check.md`, `scripts/analysis/team_pc_check.py`), on the rebuilt season CSVs.
- League totals: on-ball, off-ball and transition PC each add up to within ±0.13 per 100 team possessions in every season. The old Floor raising column added +0.14 to +0.44 on top; the centred volume part adds nothing.
- Team totals against team points above average, 390 team-seasons: slope 0.85, correlation 0.77. The volume part on its own has a slope of 0.00. No sign of advantages counted twice: team PC moves a little less than team scoring, not more.

---

## Step 11 — Small fixes (independent)

- **Explainer gaps.** Expected off-ball plays also scale by coverage, the share of his possessions that NBA.com records in play-type data. Expected transition plays include transition passing. Shot-quality padding rescales each passer's estimate so the league average matches, counts xFG below 0.40 as 0.40, and adds 50 assisted makes at league quality.
- **Blank columns.** A player with passing plays but no on-ball scoring row shows blank On-ball and Playmaking columns, although his passing PC counts in Total PC (the `has_ob` mask in `phase6_assemble`).

**Status: done 2026-12-06.**
- Explainer gaps filled.
- `phase6_assemble`: a player has on-ball data if he has an on-ball scoring row or half-court passing plays. Playmaking PRF and plays come from half-court passing plus his transition passing in phase 4, and show when he has on-ball or transition data. On-ball PC is now filled for 488 players in 2024-25, up from 408.
- Test 2f (On-ball PC = scoring + playmaking) now runs on every row. All 14 seasons rebuilt; tests 1482/1482 pass.

---

## Step 12 — Shot quality between passer and shooter

**The problem.** A passer controls how good a shot he sets up, not whether it goes in, so from 2025-26 on we pull his passing toward the quality of the shots his passes set up. The shooter is judged against the play-type average, so a shooter who gets better-than-average shots from his passers gets credit for that too. Across the league this nets out, but it moves credit between teammates: shooters next to good passers look better than they are, and shooters next to poor passers look worse. The step 10 team check can't see this, because it doesn't change team totals.

**The logic.**

- **Shots set up by a pass.** We separate how good a shot the shooter got from how well he shot it. How well he shot it is his. How good a shot he got is split between him and his passer, by a measured share. He creates some of it himself (relocating, timing a cut, spacing), and his passer creates the rest. We count each shot's quality once.
- **Shots he made for himself** (on-ball plays, putbacks, pull-ups after a dribble move): no change.
- **Seasons:** 2025-26 on, where NBA.com has per-shot xFG. Earlier seasons keep the current method (as for item G).

**How we measure it.**

1. **Misses.** We see the passer on made shots only. As for the passer's shot-quality estimate (`scripts/calculate/shot_quality.py`), each assisted make with an xFG of q stands in for 1/q attempts of that quality, so points ÷ estimated attempts gives the expected points per attempt of the shots he got, misses included. His own shot-making mostly drops out: if he makes 20% more than xFG on every kind of shot, each make stands for 20% fewer attempts and the average comes out the same. Same rules as the passer side: shots after a dribble move left out, xFG floored at 0.40, extra makes at the league's quality for players with few makes.
2. **Kinds of shot.** We compare each shooter with the league within the kinds of shot from NBA.com's tracking data that can follow a pass within one dribble: catch-and-shoot (twos and threes apart), one-dribble pull-ups, and finishes inside 10 feet. We sort each shot from distance, the three-point flag and its play-by-play description, and check the counts player by player against his tracking totals.
3. **The share.** Each assisted make names both players, and most players pass to and receive from several teammates. So we split each shot's quality into a passer part and a shooter part, and measure how much of the variation between players belongs to each.
4. **Passers.** Each passer's shot-quality estimate drops his shooters' parts.
5. **Play types.** We spread a shooter's change across his play types with the table of play types by kind of shot in `docs/pct_ast_pts_in_pa_spec.md`, applied to his own makes by play type. Errors in that table move the change between his play types (and between Off-ball and Transition PC), not his total.

**Tests before adopting**, on 2025-26:

1. Does the quality of shots a shooter gets from passes differ between shooters by more than noise? Compare the first and second halves of the season.
2. How much of it is the shooter's own: the split between passer and shooter.
3. How well the shot sorting matches each player's tracking totals.

Then rerun once 2026-27 is complete, for a year-to-year check. Write up in `docs/shot_quality_split_results.md`.

**Status: built 2026-12-07.** Tests on 2025-26 in `docs/shot_quality_split_results.md` (`scripts/analysis/shot_quality_split.py`).

- **Pipeline:** `scripts/calculate/passer_shooter_split.py`. Each shooter's baseline adds the shot quality his passers set up for him, spread across his play types (Phases 1b and 4); each passer's shot-quality estimate leaves out his shooters' part (`shot_quality.py`). Seasons from 2025-26 on; columns unchanged. Players with no play-type row get no change (15 points of 348 moved in 2025-26).
- **Rebuild:** 2025-26 and 2026-27. Among qualified players in 2025-26, Total PC/75 moves by SD 0.03 (largest 0.11); rank correlation with before 0.9996; every category still nets to zero. Tests 2zb and 2zc added; 1427/1427 pass.
- **Docs:** spec (Phase 3 split, Phase 1b and 4 baselines, constants), explainer section 2.1 and item G.

The test results:

- **Test 1.** Shooters do get different quality from passes, beyond noise: correlation 0.51 between alternate games, 0.41 between the first and second halves. The spread beyond noise is small: 0.02 points per attempt.
- **Test 2.** About 90% of that variation belongs to the shooter (0.89 to 0.92, with finer kinds of shot too). Where a shooter stands, how he moves and how he finishes set most of the quality of the shots he gets; his passers set about 10%.
- **Size.** Splitting it would move shooters by SD 0.03 PC/75 (largest 0.10) and passers by about the same, against a spread in Total PC/75 of about 1.6. The largest moves are Lakers shooters (good looks from Doncic and Reaves) and Kings and Wizards shooters (poor looks).
- **Test 3.** Sorting shots by distance, three-point flag and description matches NBA.com's tracking totals player by player (correlation 0.99 to 1.00; totals within 4% to 11%), so the sorting would work if we needed it.
- **For item G (passer shot-quality padding).** Across passers, most of the variation in the shot-quality estimate is the passer's own; about a third comes from the shooters he passes to, partly offset. Worth keeping in mind at the end-of-2026-27 recheck; no change now.

Earlier attempt: tagging each shot with a play type from its description. Player by player, those counts correlate 0.81 (catch-and-shoot) to 0.98 (putbacks) with play-type shot counts, but the totals don't match: drives out of spot-ups and handoffs carry the "driving" tag, and nothing picks out roll-man shots. The logic above doesn't need a play type for each shot.

## Step 13 — Later

- Hoops Junkie: conversation with Glenn on the two hosting models (direction notes, section 3D). Include the position index question from step 2.
- Off-ball passing (`docs/consistency_check.md`, item I): revisit if we find a source that tags passes by dribbles or touch time.

## Settled

- Step 4: no preset cutoff; review results together, weighing absolute PC changes as well as rankings (2026-12-03).
- Volume unit: per 100 player possessions (`pbp__OffPoss`) (2026-12-03).
- Minimum possessions for fits: 600, matching floor raising (2026-12-03).
- `docs/methodology_explainer.md` describes how the system should work; steps 8 to 11 bring the code in line with it (2026-12-06).
