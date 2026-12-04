# Plan: Update Floor Raising Regression Coefficients

## Goal

Re-derive the floor raising quadratic regression coefficients (`FR_INTERCEPT`, `FR_LINEAR`, `FR_QUADRATIC`) using data from all 13 seasons (2013-14 through 2025-26). Produce a standalone, re-runnable script and a methodology doc.

## Background

The floor raising regression approximates the **cumulative floor raising curve** (Figure 5 on the BUCKETS website's "Westbrook Theorem" page). The idea:

1. NBA teams use ~75-80 on-ball plays per game (under the current pipeline definition; the Westbrook Theorem article references ~90 using a broader playmaking definition — see Step 2b).
2. A player who absorbs N on-ball plays displaces the team's N worst on-ball possessions.
3. Even at average efficiency (0 rORTG), displacing bad possessions has value.
4. The cumulative value of that displacement at each volume level N is the "floor raising curve."
5. We fit a quadratic to this curve: `floor_raising = a + b*x + c*x²`

Current coefficients (in `calculation_spec.md`):
- `FR_INTERCEPT` = 0.308596
- `FR_LINEAR` = 0.116029
- `FR_QUADRATIC` = -0.00142
- `FR_MIN_POSS` = 600

## Data Source

The season CSVs already contain the columns we need. Located at:
```
assets/data/season/league-table-YYYY.csv
```
where YYYY = 2014, 2015, ..., 2026 (representing 2013-14 through 2025-26).

Key columns from each season CSV:
- `On-ball Plays/g` — on-ball plays per game (scoring + HC playmaking)
- `On-ball rORTG` — on-ball relative offensive rating (PC per 100 plays)
- `Possessions` — total offensive possessions (for filtering)
- `Games` — games played
- `Tm` — team abbreviation (for computing team on-ball totals)
- `Has data: On-ball` — boolean flag; only include players with on-ball data

**Important:** These CSVs are the final pipeline output — they already have the calculated values we need. We don't need to re-run any pipeline phases.

## Script Location & Output

```
scripts/analysis/update_floor_raising_regression.py
```

Outputs:
```
docs/floor_raising_regression_results.md     — methodology + results doc
scripts/analysis/floor_raising_figures/       — saved charts (PNG)
```

## Algorithm

### Step 1: Load and pool all player-seasons

```python
for each season CSV (2014 through 2026):
    load CSV
    filter to: Has data: On-ball == True (or equivalent non-null check)
    keep columns: Player, Tm, On-ball Plays/g, On-ball rORTG, Games, Possessions
    tag with season label
    append to all_onball DataFrame  # no possessions filter — used for team totals (Step 2)

# Separate filtered pool for the rORTG distribution (Step 3 onward)
pooled = all_onball[all_onball['Possessions'] >= 600].copy()
```

Print summary: number of player-seasons per season (unfiltered and filtered), total pooled.

### Step 2: Compute average team on-ball plays per game

Calculate the actual league-average on-ball plays per team per game from the data, by season. Use `all_onball` (unfiltered) so we capture all on-ball plays, not just rotation players.

```python
# Team games per season. 82 for standard seasons, 72 for 2020-21.
# 2019-20 varied per team due to COVID bubble (22 teams played 8 seeding
# games; 8 non-bubble teams stopped at 64-67 games).
# 2025-26 is in-progress — use max(Games) as fallback.

SEASON_TEAM_GAMES = {
    '2013-14': 82, '2014-15': 82, '2015-16': 82, '2016-17': 82,
    '2017-18': 82, '2018-19': 82,
    '2020-21': 72,
    '2021-22': 82, '2022-23': 82, '2023-24': 82, '2024-25': 82,
}

# 2019-20 per-team games (W+L from final standings)
SEASON_2020_TEAM_GAMES = {
    'MIL': 73, 'TOR': 72, 'LAL': 71, 'LAC': 72, 'BOS': 72,
    'DEN': 73, 'IND': 73, 'HOU': 72, 'UTA': 72, 'OKC': 72,
    'MIA': 73, 'PHI': 73, 'DAL': 75, 'BKN': 72, 'POR': 74,
    'PHX': 73, 'MEM': 73, 'ORL': 73, 'SAS': 71, 'SAC': 72,
    'NOP': 72, 'CHA': 65, 'WAS': 72, 'CHI': 65, 'NYK': 66,
    'DET': 66, 'ATL': 67, 'MIN': 64, 'CLE': 65, 'GSW': 65,
}
# NOTE: team abbreviations above are standard NBA. Claude Code should verify
# these match the Tm column in the season CSVs and adjust if needed.

for each season:
    team_totals = df.groupby('Tm').apply(
        lambda t: (t['On-ball Plays/g'] * t['Games']).sum()
    )

    if season == '2019-20':
        team_games = df.groupby('Tm').first().index.map(
            lambda tm: SEASON_2020_TEAM_GAMES[tm]
        )
        team_plays_per_game = team_totals / team_games
    elif season in SEASON_TEAM_GAMES:
        team_plays_per_game = team_totals / SEASON_TEAM_GAMES[season]
    else:
        # In-progress season: max(Games) per team is the best we can do
        team_games = df.groupby('Tm')['Games'].max()
        team_plays_per_game = team_totals / team_games

    season_avg = team_plays_per_game.mean()

# TEAM_OB_PLAYS_PG = grand mean across all seasons
# Print per-season values and grand mean
```

### Step 3: Build the weighted rORTG distribution (Figure 4 basis)

The key idea: each player-season contributes `plays/g` worth of on-ball "supply" at their rORTG. Sorting this supply from worst to best gives us the marginal opportunity cost curve.

```python
# Each player-season is a row with (on_ball_plays_g, on_ball_rortg)
# Think of each player as contributing on_ball_plays_g "units" of on-ball
# supply, all at their rORTG level.

# Sort all player-seasons by rORTG ascending (worst first)
pooled = pooled.sort_values('on_ball_rortg')

# Compute cumulative plays (weighted by plays/g)
pooled['cumulative_plays'] = pooled['on_ball_plays_g'].cumsum()

# Normalize to a single team's worth of plays:
# Total supply across all player-seasons = sum of all plays/g
# A single team's share = TEAM_OB_PLAYS_PG / total_supply * cumulative
# 
# Equivalently: convert cumulative_plays to a percentile (0 to 1),
# then multiply by TEAM_OB_PLAYS_PG to get "play number on a team"
total_supply = pooled['on_ball_plays_g'].sum()
pooled['team_play_number'] = pooled['cumulative_plays'] / total_supply * TEAM_OB_PLAYS_PG
```

Now `team_play_number` maps each player-season to a position on the hypothetical average team. The 9th play (out of ~90) comes at roughly the 10th percentile rORTG, the 45th play at the 50th percentile, etc.

The marginal rORTG at any volume N = the rORTG of the player-season whose `team_play_number` bracket includes N. This is **Figure 4** — the marginal opportunity cost curve.

### Step 4: Compute cumulative floor raising curve (Figure 5)

Integrate the marginal curve to get cumulative floor raising at each volume level.

```python
# Evaluate at fine grid: N = 0, 0.1, 0.2, ..., 45.0
N_values = np.arange(0, 46, 0.1)

# For each N, the marginal rORTG = interpolated rORTG at team_play_number = N
# Use the sorted (team_play_number, rortg) pairs for interpolation
marginal_rortg = np.interp(N_values, pooled['team_play_number'], pooled['on_ball_rortg'])

# Cumulative floor raising at volume N (in PC/g units):
# = integral from 0 to N of (-marginal_rortg / 100) dx
# where x is plays/g, and dividing by 100 converts rORTG to points per play
#
# Since we have a fine grid, use cumulative trapezoid:
cumulative_fr = scipy.integrate.cumulative_trapezoid(
    -marginal_rortg / 100, N_values, initial=0
)
```

This gives us the curve: at each on-ball volume N (plays/g), the total PC/g a player generates just by absorbing that volume at average (0 rORTG) efficiency and displacing worse alternatives.

### Step 5: Fit the quadratic regression

```python
# Fit: floor_raising_pcg = a + b * N + c * N²
#
# Weighting strategy: density-based weights with a FLOOR so that high-volume
# players (Luka, Jokic, etc. at 30-45 plays/g) are not ignored.
# Pure density weighting clusters fit quality at low volumes and lets the
# quadratic diverge badly at the high end, which is unacceptable — getting
# the elite creators right matters most.

# Build weights from a histogram of actual player on-ball plays/g
density_weights = np.interp(N_values, bin_centers, bin_counts)

# Set a floor: high-volume points get at least X% of the median weight
WEIGHT_FLOOR_PCT = 0.20  # tune this — higher = better fit at extremes
weight_floor = np.median(density_weights) * WEIGHT_FLOOR_PCT
weights = np.maximum(density_weights, weight_floor)

# Fit across the full range from 0 to max observed player volume
# (not just 0-45 — use actual max from the data, e.g. ~42 plays/g)
max_volume = pooled['on_ball_plays_g'].max()
fit_mask = N_values <= max_volume + 2  # small buffer past max observed

coeffs = np.polyfit(N_values[fit_mask], cumulative_fr[fit_mask], deg=2, w=weights[fit_mask])
# coeffs = [c, b, a] in numpy convention (highest degree first)
# Map to: FR_QUADRATIC = c, FR_LINEAR = b, FR_INTERCEPT = a

# Report fit quality separately for:
# - Full range (0 to max)
# - Dense range (1-20 plays/g, where most players are)
# - High-volume range (25+ plays/g, where elite creators are)
# All three should have acceptable RMSE
```

### Step 6: Validate

1. **Plot the fit vs the analytical curve** — the quadratic should closely track the computed curve across the full range where players exist (roughly 1-42 plays/g). Show on same chart. **Annotate where Luka/Jokic-level volumes sit** (~35-42 plays/g) so we can visually confirm the fit is good at the high end.

2. **Compare old vs new coefficients** — print a table showing old and new values side by side.

3. **Segmented RMSE** — report fit quality for three ranges: dense (1-20), high-volume (25+), and full (0-max). The high-volume RMSE matters most for the use case.

4. **Impact on player rankings** — load the most recent season CSV (2025-26), recompute floor raising PC/g with both old and new coefficients, and show:
   - Correlation between old and new floor raising PC/g
   - Players with the largest changes
   - Top 20 leaderboard comparison

5. **Stability check** — fit the regression separately for each individual season and show how stable the coefficients are over time. If they're drifting, note that.

### Step 7: Output

**Console output:** Summary table of results, key validation numbers.

**Saved figures (PNG):**
- `figure4_marginal_rortg.png` — the marginal opportunity cost curve (rORTG vs team play number)
- `figure5_cumulative_floor_raising.png` — cumulative curve with quadratic fit overlaid
- `team_ob_plays_by_season.png` — bar chart of average team on-ball plays/g by season
- `coefficient_stability.png` — coefficients by individual season
- `player_impact.png` — scatter of old vs new floor raising PC/g

**Methodology doc** (`docs/floor_raising_regression_results.md`):
- Date, data range, sample sizes
- Average team on-ball plays/g by season and grand mean
- Algorithm description
- Table of results (old vs new coefficients)
- Key validation outputs
- Guidance on when to re-run

**Do NOT automatically update** `calculation_spec.md` or `build_season.py`. Just produce the new coefficients and the doc. I will update the pipeline manually after reviewing.

## Decisions

1. **Possessions filter: ≥600 for the rORTG distribution pool.** Matches the league table filter. The regression describes the opportunity cost landscape for real rotation players, not garbage-time-only guys.

2. **No possessions filter for team on-ball totals (Step 2).** When computing average team on-ball plays/g, include ALL players with on-ball data regardless of possessions. We need the full picture of how many on-ball plays teams actually use. The ≥600 filter only applies to who enters the weighted rORTG distribution in Step 3.

3. **Team on-ball plays/g: computed from data.** Sum each team's on-ball plays, divide by known team games, average across teams and seasons.

4. **Column names:** Claude Code should inspect the header row of one CSV first to get the exact column names before writing the main script. Don't guess.

5. **Games divisor for team totals: fully hardcoded.** 82 for standard seasons, 72 for 2020-21, per-team values for 2019-20 (all 30 teams hardcoded in the script from final W-L standings). Only the current in-progress season (2025-26) falls back to `max(Games)` per team.

## File Dependencies

```
# Reads from (read-only, do not modify):
assets/data/season/league-table-2014.csv
assets/data/season/league-table-2015.csv
...
assets/data/season/league-table-2026.csv

# Writes to:
scripts/analysis/update_floor_raising_regression.py
scripts/analysis/floor_raising_figures/*.png
docs/floor_raising_regression_results.md
```

## Instructions for Claude Code

1. **Start by reading this plan file** and the calculation spec's Phase 5 section.
2. **Inspect one season CSV** to get exact column names for on-ball plays, rORTG, possessions, games, and the on-ball data flag.
3. **Implement the script** following the algorithm above. Use clear section comments matching the step numbers in this plan.
4. **Run the script** and review output. If any validation check fails (e.g., curve shape is wrong, coefficients are wildly different), investigate before producing the final doc.
5. **Save all outputs** to the locations specified above.
6. **Do not modify** `build_season.py`, `calculation_spec.md`, or any existing pipeline code. This is analysis only.
