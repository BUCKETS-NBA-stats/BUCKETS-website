# Filling in every cell: plan

For review before anything is built. "Decided" marks what we've agreed; "To decide" marks open questions, listed again at the end.

## Goal

For every player-season, every play, point, shot, turnover, assist and passing play is assigned to a play type (or, for passing, to On-ball or Transition), and the pieces add up to his box score. We build this from real data as far as it goes, and estimate only what the data doesn't tell us.

## How we fill in a grid (the same way for every piece)

Each piece is a grid for each player: rows are play types or contexts; columns are what we're splitting (shot distance, turnover kind, and so on). Real data gives the totals along the edges; nothing gives the cells inside.

1. **Real totals are fixed.** Estimates only decide how to fill the cells within them.
2. **Each total comes from one named source.** Where sources disagree, the difference goes in a named cell, not spread silently.
3. **Every cell starts from a league table and is adjusted until it matches the player's real totals.** Cells his totals don't pin down stay near the table. Where we pad a player's own rate (1a, 2b), players with few plays lean on the league and players with many on their own numbers.
4. **Shapes and fitted settings are fixed constants, set offline; league averages come from each season's own data.** Shapes and settings (the starting zone table, assisted rates, the mapping table, padding amounts) live in config with their source: fitted from data, or set by judgment and checked against data. League averages (plays per possession by play type, league factors, Cleaning the Glass averages, `PCT_AST_PTS_IN_PA`) are computed from the season's data each day. Either way the daily update applies fixed rules, so it stays fast and gives the same result every time.
5. **We change a league table only when it does better on data the fit didn't see, and the result makes basketball sense.**
6. **The same choices everywhere** (rounding, padding, what counts as a play, which earlier data an estimate may use).
7. **Estimates use only data available by then:** this season and earlier ones, never later seasons. A finished season keeps the tables it ended with; only a change of method rebuilds past seasons.

## Part 1: Totals that add up to the box score

**What the gap is (checked).** NBA.com's team play-type totals cover essentially the whole box score: FGA 99.8%, turnovers 100%, points 99.2% (2016-17; 2025-26 the same once missing games are filled). So nothing is left out of play types at the team level. The gap in players' rows (about 5% of the league) comes from:

- plays NBA.com doesn't list because the player had under 10 in that play type;
- rows that were in NBA.com's data on an earlier day and later dropped out;
- games missing from NBA.com's data (2025-26 on);
- traded players' later stints in some play types (2024-25 on);
- a few players missing rows they clearly qualify for (Westbrook, below);
- technical free throws.

### 1a. One rule for every missing play-type row (Decided)

One rule covers every reason a row is missing: under 10 plays, a traded player's stint, or a row NBA.com dropped. For each team it's a grid: rows are the team's players, columns are play types, and each cell is a player's plays in a play type NBA.com didn't list for him. Real data gives both edges:

- **Columns: each team's unlisted plays.** For each play type, the team total minus the players NBA.com lists.
- **Rows: each player's unlisted plays.** His box score with that team minus his listed rows: FGA, FGM, 3PM, turnovers, and points (less the free throws in 1d). Plays aren't in the box score, so his unlisted plays are worked out from those the same way the method already counts used possessions (FGA + 0.44 × FTA + turnovers). Traded players need a box score for each team, from the player game log we already pull.

**How exact the rows are (checked).** For players listed in all 11 play types, where nothing should be missing, box-score FGA and play-type FGA differ by a median of 1-2 shots, and 90% are within 5 (2016-17, 2022-23). No player has more listed attempts than box-score attempts by over 3. So each player's unlisted shots are known to within a few attempts.

What we estimate is only where each player's unlisted plays go among the play types. Westbrook's box score says exactly how many of his shots NBA.com didn't list; his history decides how many were spot-ups and how many transition.

**Expected plays (the starting point).** Each player without a row gets expected plays there: a rate per possession times his possessions with that team.

- The rate is his own, from this season's rows for his other teams (a traded player) and from previous seasons, padded toward the league rate for his position. Only earlier data is used, never later seasons, so a season's numbers don't change after it ends.
- The position rate is the same curve the volume credit uses (`EXP_VOLUME_COEFS` × the league rate).
- The padding is chosen with the same year-over-year rule as PPPA padding.
- A player with no history (a rookie) gets the position rate.

This uses what we know about him: Westbrook, for example, likely runs more transition and fewer spot-ups than a typical point guard.

**Minimums from the play-by-play.** A player's tagged shots tell us he had at least that many attempts in a play type (3b). Westbrook's fast-break shots alone show he had transition plays. So his estimated attempts there are at least his tagged shots, turned into plays at the unlisted plays' attempts per play. For example: Transition is at least his fast-break shots that aren't putbacks, and Putbacks is at least his tips and putbacks.

**Filling the grid.**

1. Each cell starts at his expected plays, and never goes below his minimum.
2. We scale the cells in turn to match the columns (each play type's unlisted plays) and the rows (each player's unlisted plays), until both match.
3. A cell stays at 10 plays or under, because NBA.com lists every player with 10 or more. A cell goes above 10 only when the totals can't be met otherwise, and then the extra goes to the cells whose expected plays are furthest above 10.
4. Each stat (plays, FGA, FGM, 3PM, points, turnovers) is its own grid with its own real edges, all started from the same expected plays times the team's unlisted rate per play in that play type. Makes stay at or below attempts.
5. Team play-type totals hold about 99.8% of box-score FGA, so the rows add up to a little more than the columns: about 1-2 shots per player that belong to no play type. We fill the grid to the columns, then spread each player's remainder over his play types in proportion, the same way as missing games (1c).

So the only line is NBA.com's own 10. A player goes above it only when his own box score and his team's totals both say the plays are there.

**Traded players (checked).** In the play types where NBA.com shows only a traded player's first team, his later team's unlisted plays grow by about what he'd be expected to have there. In 2024-25:

| Play type | Missing stints | His expected plays there | Team's unlisted plays above normal |
|---|---|---|---|
| Spot-Up | 46 | 2,713 | 3,348 |
| Transition | 40 | 2,157 | 2,420 |
| Cut | 30 | 732 | 788 |
| Misc | 27 | 542 | 484 |
| Putbacks | 14 | 266 | 299 |

(Expected plays here are his plays per minute in the rows we have × his minutes with the later team.) So the team totals do hold his missing stint, and 1a fills it from them. In the play types where NBA.com shows both teams (ISO, PnR Ball Handler), a "missing" stint shows no extra unlisted plays: he really had under 10 there. That's why everyone is capped at 10 first, and only real leftovers go above it.

**What this replaces.** Every player now has plays in every play type: real, kept from an earlier day (1b), or estimated. Nothing counts as missing, so these go:

- `estimate_missing_stints`, `NORMAL_LEFTOVER` and the one-team play-type test;
- the coverage factor in expected plays (each player's play-type plays now add up to his box score);
- `MISSING_MIN_EXPECTED`, "unknown" rows and zero-play rows, in the volume credit and the on-ball volume part. A player's volume is now measured from his estimated plays rather than from zero, so many bench players' rPC changes.

The individual play-type "Has data?" flags still mark real NBA.com rows.

### 1b. Rows that drop out (Decided)

**Use an earlier day's row.** NBA.com sometimes lists a player's play type one day and drops it later. Example: Russell Westbrook (Sacramento 2025-26) had 286 spot-up and 197 transition plays on March 29; transition was gone by April 9 and spot-up by April 12. Between March 29 and April 12, 8 rows with 10+ plays dropped out (699 plays). Staging already falls back to the previous day when a player is missing from the whole play-type file, but not when a single row drops out. We extend it to single rows: if a row was there yesterday and isn't today, keep yesterday's numbers and flag them. The kept numbers stop growing, so any plays he adds afterwards show up in the team's unlisted plays and are split as in 1a. This runs before 1a.

- *From now on:* this runs daily and keeps working from each day's staging.
- *Past seasons:* git has daily staging copies for some dates (2025-26: January 11-14 and March 29 - April 12). Before that there is no history to fall back on, so 1a fills in.

### 1c. Games missing from NBA.com's data (Decided, already built)

NBA.com's team totals miss the same games as its player rows, so there's nothing in them to split. Staging scales each player's rows up by his games / his games covered, and each team's totals by its games / its games covered. This comes first, so 1a works on full-season numbers on both edges: players' box scores cover every game.

### 1d. Free throws outside play types (Decided)

Only technical free throws are outside NBA.com's play types. We checked each kind against the gap between each player's box-score points and his play-type points (players with all 11 rows, 2013-14 to 2024-25): each made technical adds 1.07 points to the gap, so technicals are entirely outside. Each made flagrant adds 0.33, away-from-play 0.37, clear-path 0.69 and take-foul 0.72, so NBA.com already counts most of these in its play types. Those kinds stay in the normal fill, which keeps them from being counted twice.

| Kind | Made, 2024-25 | Points columns | Points created (PC, rPC, rORTG) |
|---|---|---|---|
| Technical | 882 | On-ball | Not counted |
| Flagrant, away-from-play, clear-path, take foul | 442 | Where the fill puts them | As any play-type points |

**Two kinds of points.** The Points columns show the points he actually scored, so his contexts add up to his box-score points. Points created count only points from plays. A technical free throw comes from no play of his, and the team picks who shoots technicals, so making one doesn't raise his rPC.

**Finding them.** The play-by-play names each kind. From 2026-27 the feed no longer labels take-foul and away-from-play free throws, so an unlabelled free throw takes the kind of the last non-technical foul before it (checked on 2025-26, where both labels exist).

### 1e. Rounding (Decided)

We round only when recovering a real whole count from NBA.com's rounded rates: turnovers from turnover frequency × possessions, and 3PM from eFG%. We never round when splitting an estimate. Every estimated cell is kept as a decimal and rounded only for display; decimals still add up exactly. This drops the rounding in:

- the half-court Scoring TOVs total (`round(ScoringShareOfTOV × …)`) and its split across play types;
- transition Scoring TOVs (`round(TOV Total × ScoringShareOfTOV)`).

### 1f. Marking estimated players (Decided)

Every player now has some estimated plays, so the dagger is kept for players where it really matters. Each player-season gets the share of his play-type plays given above the 10-play line in 1a: a traded player's missing stint, or a row NBA.com dropped. Under-10 fills don't count, since every player has them and they're small by construction. The dagger shows when that share is above 10%.

### 1g. Seasons in the old Synergy downloads (Decided, built)

Synergy recorded the rows NBA.com leaves out, and real data beats an estimate. Our archive of Synergy's files (`scripts/ingest/synergy_archive.py`) covers the regular seasons 2005-06 to 2022-23 in full and 2023-24 to March 20, 2024. Where both have a row, the source that saw all his games wins: NBA.com's row unless it covers fewer games than he played (box score) and Synergy's covers more (Synergy's own games count can run high, so it counts only up to his box-score games). They agree within 2 plays on 98.6-100% of rows. Every row where they differ by more than 5 plays and 10% (76 rows, all in 2014-15, 2015-16 and 2019-20 to 2022-23) is an NBA.com row missing games: NBA.com's games for the row are below his box-score games (Boban Marjanovic 2019-20: 23 of 44; JaVale McGee 2022-23: 12 of 42), while Synergy's match them and its rows add up to his box-score shots.

- **2013-14 to 2022-23:** every row NBA.com doesn't list takes Synergy's numbers. NBA.com's rows plus Synergy's add up to each team's play-type totals, so nothing is left to estimate except each player's small remainder (as in 1a, step 5). Against Synergy, the 1a estimate was off by about 1 play in a typical row and 4-6.5 plays in the worst 10%, and put 800-1,200 plays a season in rows that had none.
- **2023-24:** what Synergy saw to March 20 is each row's minimum, and the estimate adds only the rest of the season: each row starts at Synergy's count plus his expected plays in his games after March 20, and the grid runs as in 1a. Example: Jalen Brunson's Misc row (not listed by NBA.com) had 70 plays by March 20; the 1a estimate gave him 23 for the season, the new fill 78.

## Part 2: Assists and passing plays

### 2a. Assists (Decided)

Split between On-ball (half court) and Transition only, in proportion to his estimated half-court and transition passing points, as now.

### 2b. Assists on shots after a dribble (Decided, built)

NBA.com's potential assists count only passes followed by a shot within one dribble, but its assisted points count every assist. Each passer's assisted points are multiplied by his own share within one dribble, not one league share for everyone. Details and results: `docs/calculation_spec.md` (Phase 3a) and `docs/passer_dribble_share_results.md`.

- **His share.** His share of assisted points on shots without a dribble word in the play-by-play, divided by the league's, times the league value (PCT_AST_PTS_IN_PA, 0.817 in 2025-26), never above 1. Descriptions only roughly track dribbles ("driving" covers one-dribble drives too), so we use his difference from the league, not the level.
- **Arenas.** Each arena's scorekeepers write dribble words more or less often (Golden State's 5.4 times the average in 2013-14; 0.87 to 1.17 across arenas in 2025-26). Every team plays in every arena, so we fit an effect for each arena each season, with each team's style taken out, and compare each passer's shots with what the arenas he played in record for an average team.
- **Padding.** 200 assisted points toward the league, the least within 0.3% of the best year-over-year error, the same rule as PPPA. Only this season's passes count, as for padded PPPA.
- **Seasons.** From 2015-16 on, passers' own shares predict the other half of their games better than the league value. In 2013-14 and 2014-15, with arenas taken out, they don't, so every passer gets the league value.
- **Effect.** High-volume creators whose passes lead to catch-and-shoot shots gain (2025-26: Castle +1.7 Total rPC/75, Avdija +1.6, Gilgeous-Alexander +1.3); bigs and teams whose shooters often drive after the pass lose (Cam Spencer −1.0, Claxton −0.6). For players with 2,000+ possessions the median change is 0.05 to 0.15 a season.

## Part 3: Shot distances by play type

### 3a. Distance totals from NBA.com (Decided, built)

Each player's totals by distance come from NBA.com, which Basketball-Reference also uses. Basketball-Reference is no longer fetched. Details: `docs/calculation_spec.md` (Shot zones, under Raw Data Sources).

- **Through 2019-20: NBA.com's shot chart.** The older play-by-play rounds distance to the nearest foot, so a "3 ft" shot can fall on either side of the 3-foot line (zone shares off by 1-3 points on average). The shot chart has each shot's exact spot and joins to the play-by-play on game and event number (99.9% of shots). It takes 30 requests per season (one per team), once. The live play-by-play, which 2019-20 has for most games, measures from a point about half a foot further back than the chart, and Basketball-Reference's 2019-20 zones follow the chart, so every 2019-20 shot takes the chart's distance.
- **From 2020-21 on: the live play-by-play,** to a tenth of a foot.
- **Zones:** under 3 ft, 3 to under 10, 10 to under 16, 16 to the three-point line, threes.
- **Checked against Basketball-Reference** for players with 300+ FGA, every season 2013-14 to 2025-26: zone shares off by 0.03 to 0.30 percentage points on average, and no player off by more than 1.8 points in any zone.

After Part 1, play-type FGA adds up to box-score FGA, so the totals no longer need scaling down.

### 3b. Tags and descriptions as limits (Decided, built)

A tag or description tells us which play types a shot can have come from, but not every shot from a play type is tagged. So each one sets a minimum, not a total; missing tags only make a minimum looser, never wrong. Makes and attempts get separate minimums, since tags may be on makes more often.

**How they enter the estimate:**

- *Totals (1a):* a player's estimated attempts in a play type are at least his shots that can only be that play type.
- *Distances:* each described shot has a set of play types it can come from. In each distance band, a player's shots in those play types must be at least his described shots. During the scaling, whenever a play type's shots in a band fall below a minimum, we raise them to it and take the difference from his other play types in that band, in proportion. This is the same kind of step as keeping makes at or below attempts.
- *When a minimum can't be met:* if a player's described shots are more than his play types or the distance band can hold, the minimum is cut to what they hold. In 2013-14, 2016-17 and 2024-25 this never happens at the team level. The build reports the minimums the estimate misses by more than half a shot: in 2024-25, 531 of 28,263, 598 shots in all.

**Mapping table.** Shares and rates are from 2024-25. Words match the live play-by-play ("running", "cutting") and the older one ("Running Layup Shot", "Cutting Dunk Shot") alike. A shot matching several rows takes the first one.

| # | Description | Shots | Can only be | Ruled out | Open | Evidence |
|---|---|---|---|---|---|---|
| 1 | Tip, Putback | 4.5% | Putbacks | everything else | | All second-chance, never assisted. Never more than a team's Putbacks FGA (82% of it now, 49% in 2013-14). 5% also carry the fast-break tag (a missed fast-break shot put back in), so this row comes first. |
| 2 | Fast-break tag, or Running (2015-16 on) | 11.8% | Transition | everything else | | Running shots are tagged fast break 99-100%; 2,056 tagged shots aren't "running", 104 "running" shots aren't tagged. Never more than a team's Transition FGA (60-65% of it now, 25-30% in 2016-17). |
| 3 | Cutting (2015-16 on) | 4.5% | Cut, Off-Screen, Roll/Pop | everything else | | 99% assisted, never fast break. Never more than a team's Cut FGA alone (62% of it now, 40% in 2016-17). |
| 4 | Alley-oop (not running) | 1.2% | | Isolation, PnR Ball Handler, Post-Up, Spot-Up, Putbacks | | 100% assisted: the shooter didn't have the ball. |
| 5 | Pull-up (not running) | 11.6% | | Cut, Putbacks, Post-Up | | The shooter dribbled into the shot. 43% assisted, so many come off a catch (spot-ups attacking a closeout, handoffs, curls). |
| 6 | Step back (not running) | 5.7% | | Cut, Putbacks | | As pull-ups, but post-ups can end in a step back. 33% assisted. |
| 7 | Turnaround, Fadeaway (jumpers) | 4.5% | | Cut, Putbacks | | Mostly back-to-the-basket moves, but they also come off a catch on the wing, off screens and in transition; 31% assisted. |
| 8 | Hook | 2.7% | | Spot-Up, Handoff, Cut, Off-Screen | | A hook isn't a spot-up, handoff, cut or off-screen shot; putbacks can be hooks. 58% assisted (post entries, rolls). |
| 9 | Driving, Floating, Finger roll, Reverse (not running) | 24.6% | | Putbacks | | Dribble finishes; 49% assisted. |
| 10 | No description (plain jumper, layup, dunk) | 31.4% | | | | 95% assisted; no rule. |

- **A rule only goes in if we're sure,** because a wrong rule forces shots into the wrong play type.
- **Rows 1-3 are checked:** in 2013-14, 2016-17 and 2024-25, no team has more tagged shots than its play-type attempts, for makes or attempts (cutting against Cut alone, so against Cut, Off-Screen and Roll/Pop together too).
- **"Running" from 2015-16 on only.** NBA.com changed how it describes shots in 2015-16, the same season "Cutting" first appears. Checked against NBA.com's Transition attempts each season:

  | | 2013-14, 2014-15 | 2015-16 to 2018-19 | 2019-20 on |
  |---|---|---|---|
  | Running shots that are jumpers or hooks | 71-74% | 24-29% | 29-42% |
  | Running layups and dunks, share of Transition FGA | 7-8% | 21-23% | 25-34% |
  | Same, correlation with a player's Transition FGA (50+) | 0.32-0.37 | 0.72-0.79 | 0.75-0.78 |
  | Running jumpers and hooks, correlation | 0.39-0.42 | 0.51-0.62 | 0.54-0.64 |
  | Players with more Running shots than Transition FGA | 1-7 | 0 | 0-1 |
  | Fast-break tag, share of Transition FGA (correlation) | – | – | 50-64% (0.92-0.96) |

  From 2015-16 on, "Running" behaves as it does in recent seasons, layups and jumpers alike, and never breaks the minimum. In 2013-14 and 2014-15 it mostly means running jumpers and hooks that aren't fast breaks: it tracks Transition weakly, and up to 7 players a season have more Running shots than Transition attempts. So in those two seasons we use no Running rule, which only makes the Transition minimum looser. Working out fast breaks from the order of plays (time since the change of possession) could fill that in later, but isn't needed.
- Even the fast-break tag puts 1-3 players a season above their Transition attempts, so the "can't be met" rule above is needed.
- **The table is reviewed once a year,** and the daily ingest reports any description not in it.

### 3c. Assisted rates by play type and shot (Decided, measured)

Used only offline, to check and fit the starting table. A rate is the share of makes that are assisted, by play type and kind of shot. We measure them over all players: his real assisted makes in each distance band (the play-by-play names the assister on every make) against his estimated makes by play type and kind. Details: `scripts/analysis/fit_assisted_rates.py`, results in `docs/assisted_rates_results.md`. All seasons together:

| Kind of shot | ISO, PnR Ball Handler | Post-Up | Misc | Roll/Pop | Handoff | Spot-Up | Off-Screen | Cut | Putbacks | Transition |
|---|---|---|---|---|---|---|---|---|---|---|
| Catch-and-shoot | none | 1.00 | none | 1.00 | 1.00 | 1.00 | 1.00 | none | none | 1.00 |
| Pull-up | 0.00 | 0.09 | 0.00 | 0.85 | 1.00 | 0.85 | 0.85 | none | none | 0.49 |
| 0-10 ft | 0.00 | 0.45 | 0.00 | 1.00 | 0.36 | 0.81 | 0.95 | 1.00 | 0 | 0.64 |

- **Catch-and-shoot shots are assisted every time, in every play type.** Measured from tracking alone, with no estimate, 99-100% of catch-and-shoot threes are assisted in every season.
- **Handoffs differ:** a pull-up straight off a handoff is assisted every time, other off-ball pull-ups 85% of the time, and a drive after a handoff 36%.
- **Each season uses its own rates,** from that season and the one before (weighted 1.0 and 0.7), because some rates have moved: transition pull-ups from 0.15 (2013-14) to 0.65 (2025-26), Spot-Up shots inside 10 ft from 0.43 to 0.79. Two seasons predict the next season's assisted makes 1.5% better than one, and within 0.1% of three.
- **More assisted dribble shots also come from what players shoot.** Assisted step-back threes rose from 88 in 2013-14 to about 1,000 a season, while the share of step-backs that are assisted stayed between 0.31 and 0.39: players take far more step-backs and pull-ups after a catch.
- **Checks:** with a flat starting table, rates move by 0.07 or less, except off-ball pull-ups (0.85 to 1.00) and transition pull-ups (0.49 to 0.34), which cover few makes. Leaving out each team in turn moves none by more than 0.09, so arena scorekeeping doesn't bias them.
- **What they add to the check:** counting every make in Spot-Up, Off-Screen, Roll/Pop, Handoff and Cut as assisted and every other one (Transition left out) as unassisted puts 7.8% of assisted and 8.4% of unassisted makes in the wrong distance band. With the rates, 5.1% and 4.9% (players with 100+ of each, 2013-14 to 2025-26).

**Do the play types match these groups? (checked)** Across 1,575 player-seasons (2016-17, 2018-19, 2021-22, 2023-24, 2024-25; 200+ play-type FGA), we fit each player's catch-and-shoot attempts from NBA.com's tracking to his attempts in each play type.

- ISO, PnR Ball Handler and Misc come out with no catch-and-shoot shots, as the starting table assumes.
- Post-Up comes out at about 15% of its attempts as catch-and-shoot twos. That fits how tracking counts them: a catch in the post and a jumper from 10+ ft without a dribble is catch-and-shoot. The same players run Post-Up and Roll/Pop, so the fit can't fully separate the two; this is a lead, not a measurement.
- Only 0.44% of catch-and-shoot attempts are more than a player's attempts in his off-ball play types and Transition.

So the starting table should give Post-Up a catch-and-shoot share of two-point jumpers, set in the 3d fit.

### 3d. Fitting the starting table (offline; Decided, built)

Only the starting zone table is fitted. The other tables are measured directly (assisted rates, play-type rates) or set by review (the mapping table), so there's nothing in them to fit. The order is:

1. Mapping table (reviewed).
2. Assisted rates (measured from the per-shot data).
3. Starting table: every row at once, with the first two fixed.

We fix the assisted rates before fitting because otherwise the fit could trade the two off: a rim share that's too high could be covered by an assisted rate that's too low, and both would look fine on the check.

Starting from your table, each change costs something, measured as a percentage of your number. The computer lowers the share of each player's assisted and unassisted makes placed in the wrong distance band, plus that cost; with the assisted rates fixed, the two are sides of the same estimate. The minimums from 3b are in place throughout.

- **Which players:** all of them, weighted by attempts. The check compares shares, not totals, so a gap between a player's estimated and real assisted totals doesn't enter it directly, and after Part 1 the biggest cause of such gaps (missing rows) is gone. As a check, we also report the fit without players whose totals differ by more than 20%; if the two differ much, something is off.
- Choose how much changes cost by fitting on half the players and checking on the other half.
- Final check on seasons not used in the fit, including whether one table works for every season or the game has moved enough to need different ones.
- You approve every row before we adopt it.

**Result.** The table is in `calculation_spec.md` (Shot zones by context). Details: `scripts/analysis/fit_starting_table.py`, results in `docs/starting_table_fit.md`.

- **Score** (share of each player's assisted and unassisted makes in the wrong zone, averaged; players weighted by FGA; 2013-14 to 2025-26): 6.12% for the hand-set table, 5.78% for the fitted one. Starting every play type from the same mix scores 8.13%.
- **Cost of changes:** none. Fitting on half the players and checking on the other half, no cost did best (5.874%), and every cost up to 0.0001 came within 0.3% of it. The hand-set table was off in enough places that holding the fit near it didn't help.
- **One table for every season.** We fitted a table for each season on that season and the 1, 2, 3, 4, 6 or all seasons before it, and scored each on the next season (`scripts/analysis/fit_season_tables.py`, results in `docs/season_tables_fit.md`). From 3 seasons up, every window scored 5.91%. The longer the window, the less the table moved from one season to the next (a number moved 0.065 on average with 3 seasons, 0.038 with all of them), and short windows made league numbers jump (Misc twos at 10-16 ft between 5% and 41% of the play type's twos). League trends such as the drop in long twos still show up with one table, because each player's own totals change.
- **Reviewed:** the league numbers the table gives each play type in each season (`docs/starting_table_by_season.md`), and twelve players' grids, nine stars and the three the check scores worst (`docs/player_grid_check.md`). None has an impossible mix. The worst cases come mostly from the league-wide assisted rates (a point guard's own fast breaks are assisted less often than the league's), and one from the method: each distance gets one factor across all of a player's play types, so Dirk Nowitzki's long catch-and-shoot twos pull his isolations out to 16 ft and beyond.
- **Checked: small samples.** In cells with only a few shots, a player's FG% can look extreme (Giannis Antetokounmpo 2024-25: 2% on 12 catch-and-shoot Spot-Up threes). It follows from his own numbers: he made 2 catch-and-shoot threes all season, and his roll-and-pop plays, almost all catch-and-shoot, account for both, so his spot-up catch-and-shoot threes have almost no makes; only how many attempts they had is estimated. Across 2013-14 to 2025-26, play type and zone cells with 10+ attempts sit more than 3 standard deviations from the player's own zone FG% 0.17% of the time, against 0.23% from luck alone, so we don't pad these percentages.

## Order, and what runs daily

1. **The play-by-play ingest.** Done for every season; it feeds the minimums in 1a and the free throws in 1d.
2. **Part 1 (totals).** Next: it changes the totals every grid matches.
3. **Part 2b (passer dribble share).** Independent of everything else; can run alongside Part 1.
4. **Part 3a (distances from NBA.com) and 3b in the distance estimate.** Built.
5. **Part 3c and 3d.** Last, offline. Both done.

**Daily:** Part 1, 2b, 3a and 3b run in the daily update: each is a fixed rule applied to the day's data. The play-by-play ingest fetches only new games.

**Building it.**

- **One play-by-play fetch.** `nba_pbp_shots.py` is the only script that fetches play-by-play. `nba_shot_quality.py` fetches only NBA.com's shot log and joins it to the saved games, instead of fetching the live play-by-play again.
- **Production has the data.** Raw data isn't in git, so the saved games (1.1 GB, every season) were copied from the dev folder to the production folder. The daily run adds new games from there.
- **Shot chart for 2013-14 to 2019-20** (3a): 30 requests per season, once; from 2020-21 on we use the live play-by-play.
- **Per-team box scores for traded players** (1a): from the player game log.
- **Docs and tests:** `calculation_spec.md`, the methodology page and `tests/test_end_to_end.py` are updated with each part. The test suite also checks that each player's contexts add up to his box score.

## Refreshing the offline tables

How often each is refreshed depends on how much it moves the results.

| Table | When | Why |
|---|---|---|
| League play-type rates per possession (1a), league dribble share and arena effects (2b) | Daily, from the season's own data | Already computed from the current season; no schedule needed. |
| Assisted rates (3c), starting zone table (3d) | Once a year, after the last day of the regular season | The table decides every player's shot distances by context; the rates are used only to fit it. We refit the table on every finished season and, once you've approved the rows, rebuild every season with it. One more season out of thirteen or more moves the table little, so once a year is enough. |
| Padding for 1a and 2b | Last day of the regular season | They move only a few players, and change little from year to year. |
| Mapping table (3b) | Before each season | Changes only when NBA.com changes its descriptions; the daily ingest reports new ones in between. |

**Past seasons are frozen, except for the starting zone table.** A refit applies to the current season from then on; a finished season keeps the tables it ended with. Past seasons are rebuilt only when the method changes (as with this plan), and then each past season gets tables fitted on data up to that season. The starting zone table is one table for every season, so each year's refit rebuilds every season's shot distances by context.

## To decide

Nothing open.
