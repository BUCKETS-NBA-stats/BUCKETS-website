# BUCKETS Project Plan & Progress

## Overview
BUCKETS is a custom NBA stats website at creatingbuckets.com, hosted on Cloudflare Pages. The goal is to fully automate the data pipeline from raw source data → calculated metrics → published website, replacing manual Google Sheets workflows.

## Architecture
- **Website**: Static HTML with our own stylesheets (assets/css/base.css for the defaults, site.css for the look, stat-tables.css for the stats tables), DataTables, jQuery, Papa Parse. Every page's shared head, top bar and footer live in partials/ and scripts/site/build_nav.py copies them into the pages. The old HTML5 UP theme files (main.css and its scripts) are only for the old test pages and aren't published
- **Data pipeline**: Python scripts running on a local Windows machine, pushing to GitHub
- **Hosting**: Cloudflare Pages (project buckets-website) builds the site on every push to main: scripts/site/build_publish.py copies the site's files into _site/, which Cloudflare publishes at creatingbuckets.com (and www.creatingbuckets.com). The old GitHub Pages address (buckets-nba-stats.github.io/BUCKETS-website) still serves the repo, but every page sends its visitors on to the same page at creatingbuckets.com (the first line of partials/head.html)
- **Repo structure**: Two local clones — `C:\BUCKETS\dev` (development/testing) and `C:\BUCKETS\prod` (daily scheduled runs). Both track the same GitHub repo.
- **Daily automation**: Windows Task Scheduler runs `scripts/local/update.ps1` from `prod` at 8, 9, 10, 11 and 12 each morning, Central (registered by `scripts/local/create_scheduled_task.ps1`). NBA.com posts the night's tracking data some time between about 7:30 and 10:30: each try refreshes once every game of the newest night has it, the noon try refreshes anyway, and later tries stop once the day's refresh is done (logs/last_refresh_date.txt; `update.ps1 -Force` runs it now). Games whose tracking data isn't posted yet are left out of every source until it is (scripts/ingest/nba_tracking_posted.py)
- **Season types**: each season has a regular season and a playoffs. Playoff files end in `-playoffs` (or `__playoffs` in staging); docs/playoffs_plan.md has the method

## Data Flow
NBA.com API (traditional + passing, 11 play types, tracking shots, play-by-play (shots, possessions, turnovers, league averages), shot chart before 2019-20,
  shot quality (xFG) from 2025-26, playoff opponents)
Basketball-Reference (positions)
↓
scripts/ingest/*.py → assets/data/raw/{season}/{type}/ (not committed)
↓
scripts/stage/build_stage_season.py → assets/data/staging/{season}__{type}.parquet (350 cols)
↓
scripts/qa/validate_stage_season.py (QA gate)
↓
scripts/calculate/build_season.py → assets/data/season/league-table-{year}[-playoffs].csv (297 cols)
                                  + assets/data/shot-chart/shot-chart-{year}[-playoffs].csv (181 cols)
build_season.py --baseline title  → assets/data/season-title/league-table-{year}.csv (regular season; + Ceiling factor)
↓
scripts/build_master.py → assets/data/league-table-combined.csv, shot-chart-combined.csv, league-table-combined-title.csv
↓
scripts/site/build_site_data.py, build_peaks.py → assets/data/site/, league-table-site*.csv, all-time-peaks*.csv
↓
tests/test_end_to_end.py (gate) → commit + push → Cloudflare Pages publishes the website (scripts/site/build_publish.py)

## Key Metrics / Columns
- PC = Points created: points the player scored or set up, including free throws
- rPC = Relative points created: PC minus the baseline (value added)
- In code, `prf` names hold PC and `pc` names hold rPC
- cORTG = points per 100 plays above baseline (stored as rORTG)
- cUSG% = total creation usage (c for creation)
- What drives rPC: cTS, cPassEff, cTOV%, cPlays (stored as rTS, rPE, rTOV, rPlays). The c means "context-relative": compared with the baseline for his kinds of plays and volume, not the league average (elsewhere rTS and rORTG usually mean compared with the league). The site shows the c names; the CSV columns and code keep the r names
- On-ball / Off-ball (Space, Crash, Connect) / Transition splits; Roll/Pop is valued as one play type and shown as rolls (Crash) and pops (Space)
- Components of Total rPC: Score / Pass
- Title-team baseline: the regular season measured against a title winner's teammates instead of the whole league (scripts/calculate/title_baseline.py; the fixed settings are TITLE_BASELINE in config.py). Each team's weight comes from its regular-season net rating (NBA.com) and the title odds that go with it. The site's Baseline menu switches to it (`?baseline=title`); the playoffs have the league baseline only
- Ceiling factor: how much of a player's value holds up against the title-team baseline, compared with players of the same value against the league, per 75 possessions. 100 is typical, 10 points per standard deviation from the line (CEILING_FACTOR_LINE in config.py); blank under 250 possessions. All-time peaks: the same formula on the span's rPC per 75 possessions (its seasons weighted by possessions)

## Multi-Phase Plan

### Phase 0 — Publishing automation + global canonical naming ✅ COMPLETE
- Manual refresh in Google Sheets → export CSVs → push → GitHub Actions rebuilds combined master + deploys
- Player name canonicalization via mappings/player_aliases.csv

### Phase 1 — Canonical player identity (crosswalk) ✅ COMPLETE
- Global mapping across all seasons
- ASCII display names (e.g., "Nikola Jokic")
- Built from per-season Name Fixer CSVs in mappings/name_fixer_inputs/

### Phase 2 — Source adapters / automated ingest ✅ COMPLETE (as of 2026-03-29)
All data sources automated:
- **NBA.com traditional + passing** (existed before Phase 2): `scripts/ingest/run_ingest.py`
- **NBA.com play types ×11** (ISO, PnR BH, Roll/Pop, Post-Up, Spot-Up, Handoff, Cut, Off-Screen, Putbacks, Misc, Transition): `scripts/ingest/nba_playtypes.py`
- **Possessions and turnovers by type** (counted from NBA.com's play-by-play): `scripts/ingest/nba_pbp_possessions.py`
- **League averages** (half-court points per play, offensive rebound rate, putback points per play, counted from NBA.com's play-by-play): `scripts/ingest/nba_pbp_league_averages.py`
- **bball-index**: SKIPPED — planned changes will eliminate this dependency

Later additions: tracking shots, play-by-play shots, shot chart, shot quality (xFG), Basketball-Reference positions and playoff opponents.
Staging parquet: 350 columns covering all raw source data.

### Phase 3 — Port calculations from Sheets to code ✅ COMPLETE
- All calculated columns ported: PC, rPC, rORTG, cUSG%, on-ball/off-ball/transition splits, scoring/playmaking decomposition
- scripts/calculate/build_season.py replaces the Google Sheets step entirely
- All 13 seasons (2013-14 through 2025-26) rebuilt and validated
- Daily pipeline now runs fully end-to-end: ingest → stage → calculate → master → deploy
- Test suite: tests/test_end_to_end.py (checks in tests/suite/). Nightly mode (the default) checks what the night changes: code and pages, the current season's staging, season CSV and shot chart (plus any season changed since the last daily refresh commit), the current season's shot quality, and the combined and site files. The daily job commits only if every check passes. Run `--method` in dev before pushing a calculation change: every season, the calculation's steps on 2024-25, and every past season rebuilt with today's code and compared with the committed files

### Phase 4 — Website improvements ✅ COMPLETE
- Sortable/filterable stats tables with colour scales: League summary, Team overview, Player Career, Player Snapshot, All seasons (leaders.html), Peaks (all time peaks.html)
- Our stats page (our-stats.html): what the stats are and how to read the charts. The Guide menu and a link on every stats page and article go to it. Methodology page (methodology.html, built from docs/methodology_explainer.md by scripts/site/build_methodology.py): how the stats are calculated

### Phase 5 — Playoffs ✅ COMPLETE
- Full method for every playoffs from 2013-14, with a Season type menu on each stats page
- The daily job builds the playoffs while they're on (scripts/local/playoffs_active.py)

### Phase 6 — Early seasons (before camera tracking) ✅ COMPLETE
- Regular seasons 2005-06 to 2012-13 built: play types from the Synergy archive, passing estimated from assists and the play-by-play (scripts/stage/early_passing.py). docs/playmaking_methodology.md has the method season by season
- Shot zones before 2013-14: Total only (the on-ball / off-ball zone split needs tracking)
- Playoffs 2005-06 to 2012-13 built the same way, with Synergy's playoff play types and counts (also used for the 2013-14 to 2021-22 playoffs' split)
- Methodology page: explained in its "Earlier seasons" paragraph (docs/methodology_explainer.md)

## Important Scripts
| Script | Purpose |
|--------|---------|
| scripts/ingest/nba_tracking_posted.py | Runs first each try: the games NBA.com hasn't posted tracking data (passing, touches, catch-and-shoot / pull-up shots) for yet, which come about half a day after the box score. The season totals, games with each team, play-by-play, shot quality and playoff opponents leave them out until they're posted (at most 7 days) |
| scripts/ingest/run_ingest.py | NBA.com traditional + passing totals. Where NBA.com's player game logs disagree with its league game log for a game, corrects those players' season totals from the game's box score, each run (nothing saved). Takes out the games nba_tracking_posted.py leaves out |
| scripts/ingest/nba_playtypes.py | NBA.com play types (11 categories) |
| scripts/ingest/nba_tracking_shots.py | NBA.com tracking shot data |
| scripts/ingest/nba_pbp_shots.py | NBA.com play-by-play shots: distance, description, assister; and-ones after each passer's assists and the league's points per free-throw trip. Checks every game's shots and makes against the box score |
| scripts/ingest/pbp_events.py | Reads one saved game's play-by-play the same way for both feeds and splits it into possessions with the five players on the floor (split_game); the one reader for every number we take from the play-by-play |
| scripts/ingest/nba_pbp_possessions.py | Splits the saved play-by-play into possessions with the five players on the floor for each team: each player's offensive possessions, turnovers and bad passes, and one row per possession (nba_pbp_possession_log.parquet). Checks every player's minutes on the floor in each game against the box score |
| scripts/ingest/nba_pbp_league_averages.py | The league's half-court points per play, half-court offensive rebound rate and putback points per play, counted from the saved play-by-play with Cleaning the Glass's definitions (plays split at offensive rebounds; garbage time and likely heaves left out; transition and putbacks by the time from the steal, miss or basket to the first attempt). The calculation uses them for the turnover charge (rebound rate x putback points per play) and the worth of a transition pass |
| scripts/ingest/nba_shot_chart.py | NBA.com shot chart (shot spots before 2019-20) |
| scripts/ingest/nba_shot_quality.py | NBA.com shot quality (xFG), from 2025-26 |
| scripts/ingest/bbref_positions.py | Basketball-Reference positions |
| scripts/ingest/nba_team_net_rating.py | NBA.com team net ratings, regular season: the title-team baseline's team weights |
| scripts/ingest/nba_opponents.py | Playoffs: minutes against each opponent, regular-season defences, play-in minutes |
| scripts/ingest/synergy_archive.py | Old Synergy downloads (C:\BUCKETS\Basketball Data copy.zip), 2005-06 to 2023-24 (playoffs to 2021-22, with --playoffs): play types, passes out of isolation, pick-and-roll and post-ups, assists by half court and transition. Staging uses its play types for the rows NBA.com doesn't list, 2013-14 to 2023-24, and for every row before 2013-14 (raw files needed to rebuild those seasons) |
| scripts/stage/build_stage_season.py | Merges all sources into staging parquet |
| scripts/stage/refile_turnovers.py | Before 2013-14: moves the turnovers Synergy over-filed as Misc onto each player's catch plays, at today's rates × the season's turnover level |
| scripts/qa/validate_stage_season.py | Validates staged data |
| scripts/qa/check_synergy_archive.py | Checks the Synergy archive tables against NBA.com, season by season |
| scripts/calculate/build_season.py | Calculates all metrics → season CSV |
| scripts/calculate/config.py | Loads per-season config (league averages, constants) |
| scripts/calculate/compute_pct_ast_pts.py | Computes pct_ast_pts_in_pa constant |
| scripts/calculate/title_baseline.py | The title-team baseline's changes to the league's (build_season.py --baseline title) and the Ceiling factor |
| scripts/calculate/shot_zones.py | Estimates each player's shots by zone in each play type |
| scripts/build_master.py | Combines all season CSVs into master |
| scripts/build_player_aliases.py | Builds canonical name mappings |
| scripts/site/build_site_data.py | Files the website loads (rounded, split by season and season type, and one file per player for the Player page's Career tab) |
| scripts/site/build_peaks.py | All-time peaks file |
| scripts/site/build_methodology.py | Builds methodology.html from docs/methodology_explainer.md |
| scripts/site/build_publish.py | Copies only the website's files (live pages, assets, the data the pages load, robots.txt) into _site/ for Cloudflare Pages, writes sitemap.xml, and checks every page's links. A new page is published if it is at the top of the repo and not in OLD_PAGES; a new data file or folder must be added to FILES or FOLDERS |
| scripts/site/build_nav.py | Copies partials/head.html, header.html and footer.html into every page between their marker comments; `--check` lists pages that are out of date (part A of the tests runs it) |
| scripts/site/build_share_images.py | Draws the link preview pictures (images/share/): one for the site and one per article in insights.html, with Edge or Chrome. Run it for a new article, then build_nav.py |
| scripts/site/stamp_assets.py | Tags every page's links to assets/css and assets/js with each file's version (?v=), so browsers fetch new styles and scripts with a new page |
| scripts/tools/player_explainer.py | Offline one-page rPC report for one player-season |
| scripts/local/update.ps1 | Daily pipeline orchestrator (Task Scheduler, five tries each morning): the regular season, then the playoffs while they're on |
| scripts/local/playoffs_active.py | Whether the daily job builds the playoffs |
| scripts/local/create_scheduled_task.ps1 | One-time Task Scheduler setup |
| tests/test_end_to_end.py | Test suite: nightly gate (default) or `--method` before a calculation change; writes logs/test_report.txt and logs/test_failures.txt |

## Short addresses
- creatingbuckets.com/p/jalen-brunson/2025-26 (then /playoffs or /title) opens that player-season; the saved player card shows it. `_redirects` has Cloudflare show p.html for every /p/ address, and p.html sends the visitor on to player.html, which accepts the short name. Cloudflare doesn't fill in a name inside a `?player=` address in `_redirects`, so p.html does it

## Name Resolution
- Every source joins on NBA.com's PLAYER_ID (numeric); Basketball-Reference positions and the Synergy archive match names to it through player_aliases.csv
- To fix: update Name Fixer CSV in mappings/name_fixer_inputs/, run build_player_aliases.py

## Environment
- Python venv at .venv/ in each clone
- requirements-ingest.txt: pandas, pyarrow, nba_api, beautifulsoup4, requests, pyyaml
- Windows, PowerShell, VS Code, Git

## Common Issues
- Git push/pull confusion: prod auto-commits daily; always pull before working in dev
- update.ps1 must stay pure ASCII (Windows PowerShell 5.1); after changing it, pull prod right away
- After changing any file in assets/css or assets/js, run scripts/site/stamp_assets.py: tests/test_end_to_end.py (part A) fails if a page's version tag is out of date
- To change the menu, footer or page head, edit partials/ and rerun scripts/site/build_nav.py (not the pages themselves); part A fails if a page's copy is out of date
- A failed daily run discards its uncommitted outputs; the run log (logs/update.log) lists the failed checks (all of them in logs/test_failures.txt, every check in logs/test_report.txt)
- Raw data (assets/data/raw/) isn't committed: a fresh clone needs it fetched (the test suite's --method rebuild needs every season's raw files)
- GitHub Actions "canceled" runs: normal when multiple commits push quickly
- Player name diacritics: handled by ASCII canonicalization in alias pipeline
- Multi-team players: aggregated by PLAYER_ID during staging. The season CSV's Tm is the latest team and Teams lists them all ("CHI/SAC"); the tables show 2TM with a pop-up of the teams, and the Team page lists the player on each, with whole-season numbers
