# Position index — source comparison

**Date:** 2026-12-03  
**Plan step:** 2 of `docs/2026-12-03_baseline_refinement_plan.md`  
**Requirement:** a lineup-based effective position from 1.0 (pure PG) to 5.0 (pure C), per player-season, 2013-14 onward. It must come from who a player shares the floor with and their physical size, not from the player's own stats or play-type mix (that would absorb the player-created volume we want to credit).

## Summary

| Source | Has it? | Continuous? | How derived | Seasons | Access | Verdict |
|---|---|---|---|---|---|---|
| Cleaning the Glass | Partly | No in tables: 5 groups (Point, Combo, Wing, Forward, Big). The underlying % of minutes at PG–C exists but isn't shown in the tables we could see | Orders each team's players "most point guard-like" to "most big man-like", then reads each lineup in that order. How the ordering is set isn't stated | Positions computed per season and team; site covers 2003-04 onward | Full player list needs a subscription ($5/month). Not signed in here | Too coarse unless the minute percentages turn out to be visible to subscribers |
| bball-index | Labels only (second-hand) | No: guard / wing / big | Not documented | Unknown | Paid; we planned to drop this dependency | No |
| PBPStats | No position estimate found | — | — | — | Has lineup data (only useful if we build our own) | No |
| Hoops Junkie | Unknown | — | — | — | Site returns HTTP 403 to automated access | Ask Glenn |
| **Basketball-Reference** | **Yes** | **Yes:** PG% / SG% / SF% / PF% / C% of minutes, per player-season-team | Lineup-based. Not documented on the page; a 2015 FanSided post describes it as sorting each lineup by height and filling positions in that order | 2013-14 confirmed; 2024-25 confirmed (same columns) | Public. One league page per season (13 pages for the backfill, one per day for the current season) | **Recommended** |

## Basketball-Reference details

**Page:** `https://www.basketball-reference.com/leagues/NBA_{end_year}_play-by-play.html` (e.g. `NBA_2025` = 2024-25).

**Columns:** under a "Position Estimate" header group: `PG%`, `SG%`, `SF%`, `PF%`, `C%`. The same table also has Player, Age, Team, listed Pos, G, GS, MP, on-court +/-, turnover types, fouls and more.

**Index:** `position_index = (1·PG% + 2·SG% + 3·SF% + 4·PF% + 5·C%) / 100`

Examples, read from the pages:

| Player | Season | PG / SG / SF / PF / C | Index |
|---|---|---|---|
| Stephen Curry | 2024-25 | 100 / 0 / 0 / 0 / 0 | 1.00 |
| Trae Young | 2024-25 | 100 / 0 / 0 / 0 / 0 | 1.00 |
| Mikal Bridges | 2024-25 | 0 / 2 / 83 / 16 / 0 | 3.15 |
| Draymond Green | 2024-25 | 0 / 0 / 8 / 66 / 26 | 4.18 |
| Nikola Jokić | 2024-25 | 0 / 0 / 0 / 0 / 100 | 5.00 |
| Draymond Green | 2013-14 | 0 / 7 / 62 / 31 / 1 | 3.25 |
| Kevin Durant | 2013-14 | 0 / 4 / 70 / 26 / 0 | 3.22 |
| Joakim Noah | 2013-14 | 0 / 0 / 0 / 0 / 100 | 5.00 |

Draymond moving from 3.25 to 4.18 is the kind of role shift we want the index to capture.

**Side benefit for step 5:** the table has one row per team for players traded mid-season, plus a combined row. That is how step 5 can find mid-season trades, which our season CSV's `Tm` column can't show.

**Join:** each player links to a Basketball-Reference ID (e.g. `curryst01`). Our data joins on NBA.com `PLAYER_ID`. Options: match by name through `player_aliases.csv` with a new `source = "bbref"` (same pattern as PBPStats), with unmatched names logged; or build a one-time BBRef-ID → PLAYER_ID crosswalk.

**Open questions:**
- The method isn't documented. If it is height-sorted, that suits us (physical size, not the player's own stats). Worth a spot check: players with unusual roles for their height should show their height position, not their role.
- Sports Reference's terms of use and rate limits apply to automated fetching. The load is small (13 pages once, then one page per day), but it should be checked before building the ingest.
- Percentages are rounded to whole numbers, which is fine for an index.

## Backfill results (2026-12-03)

**Decision:** Basketball-Reference chosen by the user.

**Ingest:** `scripts/ingest/bbref_positions.py --season <S> --season-type "Regular Season"` → `assets/data/raw/{season}/regular/bbref_positions.parquet` + `reports/bbref_positions.json`. One request per season. Not yet wired into staging or `update.ps1`; that is part of plan step 6.

**Matching to PLAYER_ID** (against that season's raw `nba_traditional_totals.parquet`): exact name key → `player_aliases.csv` → name with Jr./Sr./II/III/IV/V removed → `mappings/bbref_overrides.csv` (bbref_id → PLAYER_ID, 13 entries, checked first). Every suffix and alias match was reviewed by eye; all are correct.

| Season | Rows | Player-seasons | Traded | Match rate |
|---|---|---|---|---|
| 2013-14 | 611 | 482 | 63 | 100% |
| 2014-15 | 651 | 492 | 76 | 100% |
| 2015-16 | 578 | 476 | 50 | 100% |
| 2016-17 | 595 | 486 | 53 | 100% |
| 2017-18 | 664 | 540 | 59 | 100% |
| 2018-19 | 708 | 530 | 86 | 100% |
| 2019-20 | 651 | 529 | 60 | 100% |
| 2020-21 | 705 | 540 | 79 | 100% |
| 2021-22 | 812 | 605 | 97 | 100% |
| 2022-23 | 679 | 539 | 70 | 100% |
| 2023-24 | 735 | 572 | 78 | 100% |
| 2024-25 | 735 | 569 | 81 | 100% |
| 2025-26 | 733 | 582 | 72 | 99.5% (3 players with 12–45 min who aren't in the NBA.com data) |

Fixes made along the way: the server doesn't declare UTF-8, so the script forces it (otherwise "Ömer Aşık" comes through garbled). Two different Tony Mitchells played in 2013-14; they're separated by override.

**Checks:** for traded players, the combined row's index equals the minutes-weighted average of their per-team rows exactly. Among player-seasons with 1,000+ minutes (3,487), the index spreads evenly across 1–5 (mean 2.99).

### Finding: the index reflects role, not just height

The method isn't documented, and the spot check shows it is **not** a pure height sort:

| Player | Season | Index | Note |
|---|---|---|---|
| Ben Simmons (6'10") | 2017-18 | 1.26 | Point guard by role, despite his height |
| LeBron James | 2019-20 | 1.50 | His Lakers point-guard season |
| LeBron James | 2021-22 | 4.43 | Half his minutes at C |
| Josh Giddey | 2021-22 → 2024-25 | 3.25 → 1.31 | Moved into the ball-handler role |
| Nikola Jokić | every season | ~5.00 | Center despite being Denver's primary playmaker |

So ball-handling role within each lineup seems to feed the estimate, though not always (Jokić). That matches the user's concept of "where you play on the floor given who you play with". The risk flagged earlier was an index built from the player's own play-type mix absorbing player-created volume. This signal is about who handles the ball, which is mostly an on-ball question, not off-ball volume. It does mean the index moves with role changes (LeBron's swings), which step 5 has to control for when comparing players who change teams.

## Recommendation

Use Basketball-Reference. It is the only source with a continuous, lineup-based number that is public and covers all 13 seasons. Cleaning the Glass uses the right idea but only exposes five groups in its tables, sits behind a subscription, and would add a paid dependency we want to remove for Hoops Junkie hosting.

Still worth one question to Glenn: whether Hoops Junkie computes a lineup-based position. If it does, it may be a better long-term source if Hoops Junkie hosts BUCKETS.

## Sources

- [Cleaning the Glass — Player position groupings guide](https://cleaningtheglass.com/stats/guide/player_positions)
- [Cleaning the Glass — player leaderboard](https://cleaningtheglass.com/stats/players)
- [Basketball-Reference — 2024-25 player play-by-play](https://www.basketball-reference.com/leagues/NBA_2025_play-by-play.html)
- [Basketball-Reference — 2013-14 player play-by-play](https://www.basketball-reference.com/leagues/NBA_2014_play-by-play.html)
- [FanSided / Nylon Calculus — NBA position estimates 2014-15](https://fansided.com/2015/09/22/nba-position-estimates-2014-15) (describes Basketball-Reference's method as height-sorting lineups)
- [Nylon Calculus — optimizing NBA lineup fit](https://fansided.com/2020/03/02/nylon-calculus-optimizing-nba-lineup-fit/amp/) (mentions bball-index guard / wing / big labels)
