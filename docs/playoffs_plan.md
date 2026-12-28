# Playoffs: plan

We apply the full regular-season method to the playoffs, 2013-14 to 2025-26, and to each new
playoffs as it is played. Each playoff year is its own season type ("Playoffs") with its own
season CSV, shot chart file and site files.

## Why the playoffs need their own choices

A playoff year has about 85 games against 1,230 in the regular season, so about 7% of the
possessions. A typical first-round rotation player has 200-400 possessions, a finalist's star
about 2,000. League-wide, a playoff year has 470-1,100 off-screen plays and 3,100-4,600 spot-ups.
Players also face 1 to 4 opponents rather than all 29, so the defences they meet don't average out.

## Principles

We sort every number the method uses into one of five kinds:

- **Expected volume or distribution: regular-season numbers.** How much of something we expect,
  or how it splits, is a habit of the player or the league that a few playoff games measure badly.
- **What a typical player would score in the same situation: playoff averages, adjusted for his
  opponents.** Each opponent is judged by its regular-season defence.
- **His true underlying rate: the best signals available.** For passing quality, that is his
  regular season as the starting point and his playoffs on top.
- **What he actually did: as measured.** No padding.
- **Totals that must add up: the playoffs' own totals.** Filled plays add up to each team's
  playoff totals, expected plays add up to actual plays, and each category nets to zero across
  playoff players.

No table, regression or curve is fitted on playoff data.

## Each number, by kind

**Expected volume or distribution (regular season)**

- How much of each off-ball play type, putbacks and transition we expect from a player at his
  position (the position curves), rescaled so expected plays add up to the playoffs' actual plays.
- The on-ball volume part: the curve and the 0.93 share. The equal share of on-ball plays comes
  from the playoffs' own on-ball load.
- The share of each play type's volume that follows a player.
- The league's share of assisted points on shots within one dribble (PCT_AST_PTS_IN_PA).
- Each passer's own share of assisted points within one dribble: his regular-season share, used
  as it is.
- Each arena's tendency to write dribble words in shot descriptions.
- Each player's split of turnovers between bad passes and the rest: his regular-season split.
- How much a transition pass is worth relative to a half-court pass (TR_PPP_RATIO).
- Filling the play types NBA.com doesn't list (from 2023-24 on; earlier playoff years list every
  player): each cell starts from his regular-season rate that season, padded toward the rate for
  his position as in the regular season.
- The shot zone estimate's starting table, each play type's 2P% adjustment and the league
  fallbacks.
- The fixed relationships: the playmaking split formulas and their bounds, the non-pass turnover
  shares, and the free-throw assist constants.

**What a typical player would score (playoff averages, adjusted for opponents)**

- Each off-ball play type's average points and turnovers per play: Spot-Up, Off-Screen, Handoff,
  Roll and Pop, Cut and Putbacks.
- The on-ball average, over ISO, PnR ball handler, Post-Up, Misc and half-court passing.
- The transition average.

Opponent adjustment: in each of these categories, a player's baseline points per play are the
regular-season average, adjusted in two steps.

- **For his opponents.** Each team's regular-season defence is its points allowed per 100
  possessions over the league's average. His opponent factor is the average of his opponents'
  numbers, weighted by his minutes against each (NBA.com player game logs). Below 1 means
  tougher defences than the league's.
- **For the playoffs in general.** This is the part of the drop from the regular-season average
  to the playoff average that better defences don't explain: the playoff average ÷ (the
  regular-season average × the typical playoff player's opponent factor, weighted by plays in
  that category). With it, each category nets to zero across playoff players.

Example: Jalen Brunson's Spot-Up baseline points per scoring play in 2024-25.

- The regular-season average was 1.072 points per scoring play (bad-pass turnovers count as
  passing plays).
- His opponents (Detroit, Boston and Indiana) defended 1.5% better than the league: factor 0.985.
- The typical playoff player's opponents defended 2.1% better (0.979). That alone would give
  1.072 × 0.979 = 1.049, against an actual playoff average of 1.040, so the playoffs in general
  take off another 1.0% (0.990).
- His baseline points per scoring play are 1.072 × 0.990 × 0.985 = 1.046. The turnover charge is
  added afterwards, at the playoffs' Spot-Up turnover rate, with no opponent adjustment.

A typical playoff player's baseline is the playoff average, 1.040. Brunson's defences were
tougher than the league's, so his baseline is lower than the regular season's, but less so than
a typical playoff player's, whose defences were tougher still.

The code multiplies the playoff average by his factor ÷ the typical playoff player's factor. That
gives the same numbers, since the regular-season average cancels out.

The turnover penalty is the playoffs' league-wide value (the playoffs' offensive rebound rate ×
putback points per play, counted from the play-by-play), with no opponent adjustment.

**His true underlying rate (passing quality)**

- Points per potential assist, padded. Before 2025-26: 400 potential assists at his
  regular-season padded PPPA (the league's where he has none), times his opponent factor, then
  scaled by one number for the playoffs in general, so its average over playoff passers equals
  the playoffs' league PPPA. Playoff passers are better
  than the regular season's average passer, so without that scaling padding would lift them all.
  From 2025-26 on: 600 at his playoff shot-quality estimate, scaled as in the regular season. That
  estimate comes from the shots his passes set up against the defences he faced, so it takes no
  opponent factor.
- Shot-quality estimate (from 2025-26): his playoff assists' expected value, starting from 50
  assisted makes at his regular-season estimate.
- Passer/shooter split of shot quality (from 2025-26): each player's regular-season passer part
  and shooter part, applied to his playoff shots.
- Any value we would otherwise take from the league because he has none of his own: his
  regular-season value first.

The padding amounts are the regular season's.

**What he actually did (as measured)**

- His points and turnovers per play in each play type.
- His own mix of half-court and transition plays.
- His shooting by distance and his FT%, used for the shot zone estimate and TS%.
- Splitting his assists and his on-ball volume part by his own points and plays.

## Play-in games

NBA.com's playoff play types include some play-in games: the play-in-only teams of 2020-21
(Charlotte, Golden State, Indiana and San Antonio), and Portland's and Zach Collins's bubble
play-in game in 2019-20. The box score, passing and play-by-play are playoffs only. We drop play-type
rows for teams and players with no playoff game. For a playoff team whose play types show more
games than it played in the playoffs (Portland, 2019-20), each player keeps his playoff minutes ÷
(playoff + play-in minutes) of his plays, points and shots (NBA.com play-in game log).

## Teams

Each player is listed under the team he played for, taken from NBA.com's game log (his latest team
if he was traded). NBA.com's season totals sometimes give a team he joined after the season.

## On the site

- Playoff site files beside the regular season's, ending in "-playoffs": `site/{season}-playoffs.csv`
  and its shot chart file, `site/index-playoffs.json`, `site/colour-ranges-playoffs.json` and
  `league-table-site-playoffs.csv` (scripts/site/build_site_data.py).
- A Season type menu (Regular season / Playoffs) on League, Team, Player Snapshot and Player Career.
  Links and Copy Link carry `type=playoffs`.
- Cutoffs: 300 possessions for the colour scales and the League table, 150 for the Snapshot menus
  and the Team and Player Career tables (the regular season's are 1,000 and 600). Below 150
  possessions a player's playoff Total rPC/75 bears no relation to his regular season (correlation
  −0.01); from 150 up it does (0.25, rising to 0.68 at 1,000+). 300 keeps about 97 player-seasons a
  year, and its colour scales run a little wider than the regular season's (Total rPC/75 −4.3 to
  +5.1, against −3.4 to +4.0).
- All-time leaders and All-time peaks have the Season type menu too. Peaks has a Span menu: a
  player's 1, 3, 5 or 7 best seasons, or his best 3, 5 or 7 in a row. A stretch may skip one year: in the regular
  season a season that doesn't count, in the playoffs a year he played 2 playoff games or fewer. In both season types we add up the seasons and divide by their games,
  so seasons with more games count for more. Seasons count with the League table's minimum of possessions.

## Daily job

The daily job (scripts/local/update.ps1) builds the regular season, then the playoffs while they're
on: from the first game in NBA.com's playoff game log until 14 days after the last one, so late
corrections still come in (scripts/local/playoffs_active.py). The playoffs reuse the regular
season's per-player rates, so they always run after it. If NBA.com doesn't answer that check, the
job skips the playoffs that day.

## Checks

- Expected volume: playoff isolation volume runs 1.2–1.6 times the regular season's per 75
  possessions, handoffs 0.7–1.0 times; expected plays add up to the playoffs' actual plays.
- Opponent factors run from 0.93 to 1.03 each year.
- Each category nets to zero within 0.005 points per team game in every playoff year.
- Playoff Total rPC/75 for players with 300+ playoff possessions correlates 0.51 with the same
  season's regular season.
- The end-to-end tests run every per-season check on each playoff file too, and check the playoff
  site files, index and colour scales.
