# NBA.com expected field goal % (xFG%) — what the data contains

**Checked:** 2026-12-04  
**Plan step:** 7b of `docs/2026-12-03_baseline_refinement_plan.md`  
**Question:** can a pass-level playmaking measure be built from NBA.com's shot-probability data?

## Short answer

- **Per-shot xFG exists**, one request per game, with game ID and event number.
- **Passer: only on made, assisted shots**, through play-by-play. Nothing public names the passer on a missed shot.
- **Dribbles after the catch: not available per shot.**
- **Seasons: 2025-26 and 2026-27 only.**

So a per-shot measure covering every pass that led to a shot is not buildable from public data. Two narrower things are:

1. Shot quality of a passer's **assisted makes**.
2. A season-level estimate that combines **passer-to-shooter pair totals** (which include misses) with each shooter's average xFG.

## Where the numbers come from

The Inside the Game pages on nba.com load their data from two undocumented `stats.nba.com` endpoints. `nba_api` (1.11.4) has no wrapper for either. Both work from Python with the request headers `nba_api` already sends (`nba_api.stats.library.http.STATS_HEADERS`).

| Endpoint | What it returns |
|---|---|
| `shotqualityleaders?LeagueID=00&Season=…&SeasonType=…&TeamID=0` | One row per shooter, season averages. Powers the Shot Difficulty leaderboard. |
| `shotqualityshotlog?LeagueID=00&GameID=…` | One row per shot for one game. Powers the game pages on the Inside the Game home page. |

### Season leaderboard (`shotqualityleaders`)

- **Qualified shooters only:**
  - 2025-26 regular season: 125 players, fewest attempts 455.
  - 2026-27 so far: 132 players.
  - 2025-26 playoffs: 71 players.
- `PlayerID` and `TeamID` filter within that list. A player below the cutoff comes back empty (for example Al Horford, 319 attempts in 2025-26). `GameID` is ignored.
- **Fields:**
  - average xFG overall, on makes, on misses, on twos and on threes;
  - lowest xFG on a make;
  - attempts and makes;
  - FG% and 3P% above expected;
  - average defender hand height, defender distance to the ball, shooter speed, shooter rotation and defender pressure score;
  - a rank for each.

### Per-game shot log (`shotqualityshotlog`)

- **One row per field-goal attempt.** Fields:
  - `gameId`, `eventNum`;
  - shooter (`playerId`) and team;
  - `period`, `gameClock`, `shotUtcTime`;
  - `shotQuality` (the shot's xFG);
  - `success` (1 = made);
  - `eventType` (`2pt` / `3pt`).
- Video fields are included but empty.
- **Team totals** come back alongside: each team's average xFG, makes and attempts.
- **Size:** about 160–190 rows and 140–250 KB per game, so about 1,230 requests per regular season.

## The five questions

### 1. Per-shot rows or aggregates only?

Both. The leaderboard has season averages for qualified shooters. The shot log has every shot, one game per request.

### 2. Game and event IDs?

Yes: `gameId` and `eventNum`. In a checked game (WAS @ MIA, 2026-12-03, 0022600337), the shot log matched play-by-play (`playbyplayv3`) as follows:

- **Plain shots (170):** `eventNum` equals the play-by-play `actionNumber`, with the same shooter.
- **Blocked shots (10):** `eventNum` points to the block entry rather than the shot. The shot is the entry just before it, by the same shooter.
- **Missing (5 of 185):** five attempts in play-by-play have no shot-log row. All five are misses.

### 3. Passer identity, including on misses?

The shot log has no passer field.

- **Made shots:** play-by-play names the assister on assisted makes. In the checked game, 66 of 93 makes were assisted. Joining on event number gives xFG for each assisted make, credited to the passer.
- **Missed shots:** nothing public names a passer. The play-by-play line for a miss has the shooter only.
- **Season totals:** the closest thing that includes misses is NBA.com's passing dashboard (`playerdashptpass`, in `nba_api`). For each passer it lists every teammate he passed to, with passes, assists, and the receiver's makes and attempts after those passes (twos and threes split). These are season totals per passer-receiver pair, not individual shots.

### 4. Dribbles after the catch?

Not per shot. Neither the shot log nor play-by-play records dribbles or touch time.

- **Play-by-play:** has shot distance, court location and a description such as "Driving Layup" or "Fadeaway Jumper".
- **Dribble counts:** exist only as season totals per shooter, split by number of dribbles (0, 1, 2, 3–6, 7+). That is the tracking shot data the pipeline already ingests (`scripts/ingest/nba_tracking_shots.py`).

### 5. Which seasons?

2025-26 (regular season and playoffs) and 2026-27. For 2024-25 and 2023-24, the shot log returns no shots and the leaderboard returns an error. The site's season menu offers only these two seasons.

## What can be built

| Measure | Built from | Covers misses? | Seasons |
|---|---|---|---|
| Average xFG of a passer's assisted makes | Shot log + play-by-play assister | No | 2025-26 on |
| Expected makes from a passer's passes | Pair totals × each receiver's season average xFG (from the shot logs, which cover every shooter) | Yes, at season level | 2025-26 on (the xFG part) |
| Shots after a pass with ≤ 1 dribble, per shot | — | — | Not available |

## Sources

- Stat glossary: https://www.nba.com/news/inside-the-game-stat-glossary
- How xFG is made (model inputs include defender contest, shooter balance and court location): https://www.nba.com/news/intro-to-expected-field-goal-percentage
- `nba_api`: https://github.com/swar/nba_api
