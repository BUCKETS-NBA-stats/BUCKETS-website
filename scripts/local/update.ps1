# scripts/local/update.ps1
# Runs at 1 PM Central (scripts/local/create_scheduled_task.ps1), after NBA.com posts the night's
# tracking data (about 10 AM).
# Runs: pull -> tracking check -> ingest -> stage -> validate -> calculate (the regular season, then the playoffs while
# they're on) -> master -> test -> commit+push (if changed)
# Uses config from: config\buckets.json
# Writes logs to: logs\update.log
#
# KEEP THIS FILE PURE ASCII. Task Scheduler runs it with Windows PowerShell 5.1, which reads
# BOM-less UTF-8 as Windows-1252; a single em-dash turns into a stray quote and the script
# fails to parse (exit 1, nothing logged). tests/test_end_to_end.py (part A) enforces this.

$ErrorActionPreference = "Stop"

$RepoRoot = (Get-Location).Path

$LockDir = Join-Path $RepoRoot "scripts\local\.lock"
$LockFile = Join-Path $LockDir "update.lock"
$LogDir  = Join-Path $RepoRoot "logs"
$LogFile = Join-Path $LogDir "update.log"

# Every file the run writes and commits. A failed run discards its changes to these, so the next run
# starts from a clean tree.
$OutputPaths = @(
  "assets/data/staging", "assets/data/season", "assets/data/league-table-combined.csv",
  "assets/data/shot-chart", "assets/data/shot-chart-combined.csv", "assets/data/league-table-site.csv",
  "assets/data/league-table-site-playoffs.csv", "assets/data/site", "assets/data/all-time-peaks.csv",
  "reports"
)
# Set once the tree is known to be clean at the start, so a failure never discards changes the run
# didn't make
$RunStarted = $false

function Write-Log($msg) {
  $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
  "$ts  $msg" | Tee-Object -FilePath $LogFile -Append
}

function Send-Ntfy($body) {
  $topic = $env:BUCKETS_NTFY_TOPIC
  if (-not $topic) {
    Write-Log "WARN: BUCKETS_NTFY_TOPIC not set - skipping push notification."
    return
  }
  try {
    Invoke-RestMethod -Uri "https://ntfy.sh/$topic" -Method Post -Body $body | Out-Null
  } catch {
    Write-Log "WARN: ntfy notification failed: $($_.Exception.Message)"
  }
}

New-Item -ItemType Directory -Force -Path $LockDir | Out-Null
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

if (Test-Path $LockFile) {
  Write-Log "Another update appears to be running (lock exists). Exiting."
  exit 0
}

try {
  New-Item -ItemType File -Path $LockFile -Force | Out-Null

  # ----- Load config -----
  $ConfigPath = Join-Path $RepoRoot "config\buckets.json"
  if (!(Test-Path $ConfigPath)) {
    throw "Missing config file: $ConfigPath"
  }
  $cfg = Get-Content $ConfigPath -Raw | ConvertFrom-Json

  $Season = $cfg.current_season
  $SeasonType = $cfg.default_season_type

  if (-not $Season) { throw "config current_season is blank" }
  if (-not $SeasonType) { throw "config default_season_type is blank" }

  Write-Log "=== Starting update ==="
  Write-Log "RepoRoot: $RepoRoot"
  Write-Log "Season: $Season | SeasonType: $SeasonType"

  $VenvPython = Join-Path $RepoRoot ".venv\Scripts\python.exe"
  if (!(Test-Path $VenvPython)) {
    throw "Missing venv python at $VenvPython. Create it with: python -m venv .venv"
  }

  Write-Log "Checking git status..."
  $status = git status --porcelain
  if ($status) {
    throw "Working tree not clean. Please commit/stash changes before scheduled runs."
  }
  $RunStarted = $true

  Write-Log "Pulling latest main..."
  git checkout main | Out-Null
  git pull | Out-Null

  # ---- One season type: ingest / stage / validate / calculate (stop immediately if any fails) ----
  function Invoke-SeasonType($Type) {
    Write-Log "--- $Season $Type ---"
    # Games NBA.com hasn't posted tracking data (passing, touches, catch-and-shoot) for yet: every
    # ingest below leaves them out until it has, so a player's numbers don't move the next day
    Write-Log "Checking which games have tracking data posted..."
    & $VenvPython scripts/ingest/nba_tracking_posted.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Tracking data check failed (exit code $LASTEXITCODE)." }

    Write-Log "Running ingest..."
    & $VenvPython scripts/ingest/run_ingest.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Ingest failed (exit code $LASTEXITCODE)." }

    Write-Log "Running play-type ingest..."
    & $VenvPython scripts/ingest/nba_playtypes.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Play-type ingest failed (exit code $LASTEXITCODE)." }

    Write-Log "Running tracking shots ingest..."
    & $VenvPython scripts/ingest/nba_tracking_shots.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Tracking shots ingest failed (exit code $LASTEXITCODE)." }

    # Positions barely change within a season, so if the download fails, staging uses the last good
    # one (the script saves its file only after every check passes). Fatal only if there is none
    # for this season or it is more than a week old.
    Write-Log "Running Basketball-Reference positions ingest..."
    & $VenvPython scripts/ingest/bbref_positions.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) {
      $code = $LASTEXITCODE
      $slug = if ($Type -eq "Playoffs") { "playoffs" } else { "regular" }
      $saved = Join-Path $RepoRoot "assets\data\raw\$Season\$slug\bbref_positions.parquet"
      if (!(Test-Path $saved)) {
        throw "Basketball-Reference positions ingest failed (exit code $code) and there is no earlier download for $Season $Type."
      }
      $savedAt = (Get-Item $saved).LastWriteTime
      $days = [math]::Round(((Get-Date) - $savedAt).TotalDays, 1)
      if ($days -gt 7) {
        throw "Basketball-Reference positions ingest failed (exit code $code) and the last good download is $days days old ($($savedAt.ToString('yyyy-MM-dd HH:mm')))."
      }
      Write-Log "WARN: Basketball-Reference positions ingest failed (exit code $code); using the download from $($savedAt.ToString('yyyy-MM-dd HH:mm'))."
    }

    # Play-by-play (new games only): shots with distance and description, technical free throws and each
    # game's home team, for the play-type fill, shot zones and passers' shares within one dribble.
    # Not fatal: staging then uses the play-by-play saved on earlier days.
    Write-Log "Running play-by-play shots ingest..."
    & $VenvPython scripts/ingest/nba_pbp_shots.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { Write-Log "WARN: play-by-play shots ingest failed (exit code $LASTEXITCODE); using saved play-by-play." }

    # Possessions and turnovers for every player, counted from the saved play-by-play (no downloads
    # but the player game log). Fatal: staging needs them.
    Write-Log "Running play-by-play possessions..."
    & $VenvPython scripts/ingest/nba_pbp_possessions.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Play-by-play possessions failed (exit code $LASTEXITCODE)." }

    # The league's half-court points per play, offensive rebound rate and putback points per play,
    # counted from the saved play-by-play: the turnover charge and the worth of a transition pass.
    # Fatal: the calculation needs them.
    Write-Log "Running play-by-play league averages..."
    & $VenvPython scripts/ingest/nba_pbp_league_averages.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Play-by-play league averages failed (exit code $LASTEXITCODE)." }

    Write-Log "Running shot quality (xFG) ingest..."
    & $VenvPython scripts/ingest/nba_shot_quality.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Shot quality ingest failed (exit code $LASTEXITCODE)." }

    # Touches, dribbles and passes: inputs to the passing split (on-ball, connective, transition) in seasons
    # without Synergy counts. The playoffs use each player's regular-season split.
    if ($Type -eq "Regular Season") {
      Write-Log "Running touches ingest..."
      & $VenvPython scripts/ingest/nba_touches.py --season $Season --season-type $Type
      if ($LASTEXITCODE -ne 0) { throw "Touches ingest failed (exit code $LASTEXITCODE)." }
    }

    # The playoffs' opponent adjustment and play-in minutes (docs/playoffs_plan.md)
    if ($Type -eq "Playoffs") {
      Write-Log "Running playoff opponents ingest..."
      & $VenvPython scripts/ingest/nba_opponents.py --season $Season --season-type $Type
      if ($LASTEXITCODE -ne 0) { throw "Playoff opponents ingest failed (exit code $LASTEXITCODE)." }
    }

    Write-Log "Building staging..."
    & $VenvPython scripts/stage/build_stage_season.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Stage build failed (exit code $LASTEXITCODE)." }

    Write-Log "Validating staging..."
    & $VenvPython scripts/qa/validate_stage_season.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "Stage validation failed (exit code $LASTEXITCODE)." }

    # The playoffs use the regular season's share of assisted points within one dribble
    if ($Type -ne "Playoffs") {
      Write-Log "Computing PCT_AST_PTS_IN_PA..."
      & $VenvPython scripts/calculate/compute_pct_ast_pts.py --season $Season --season-type $Type
      if ($LASTEXITCODE -ne 0) { throw "PCT_AST_PTS_IN_PA computation failed (exit code $LASTEXITCODE)." }
    }

    Write-Log "Building season calculations..."
    & $VenvPython scripts/calculate/build_season.py --season $Season --season-type $Type
    if ($LASTEXITCODE -ne 0) { throw "build_season failed (exit code $LASTEXITCODE)." }
  }

  Invoke-SeasonType $SeasonType

  # The playoffs, while they're being played (scripts/local/playoffs_active.py). They reuse the regular
  # season's per-player rates, so they run after it. If NBA.com doesn't answer the check, skip them today.
  $PlayoffsBuilt = $false
  if ($SeasonType -ne "Playoffs") {
    & $VenvPython scripts/local/playoffs_active.py --season $Season
    $active = $LASTEXITCODE
    if ($active -eq 0) {
      Invoke-SeasonType "Playoffs"
      $PlayoffsBuilt = $true
    } elseif ($active -eq 2) {
      Write-Log "WARN: couldn't tell whether the playoffs are on; skipped them today."
    }
  }

  # Master is built BEFORE the test gate so the suite validates the master that will be committed
  # (otherwise the first run after adding a season fails 6b/6c against yesterday's master).
  Write-Log "Building master combined CSV..."
  & $VenvPython scripts/build_master.py
  if ($LASTEXITCODE -ne 0) { throw "build_master failed (exit code $LASTEXITCODE)." }
  & $VenvPython scripts/build_master.py --season-dir assets/data/shot-chart --output assets/data/shot-chart-combined.csv --no-name-report
  if ($LASTEXITCODE -ne 0) { throw "build_master (shot chart) failed (exit code $LASTEXITCODE)." }
  # Files the website loads: rounded copies, split by season, the index and colour scales (the
  # full-precision files stay for tests and analysis)
  & $VenvPython scripts/site/build_site_data.py
  if ($LASTEXITCODE -ne 0) { throw "build_site_data failed (exit code $LASTEXITCODE)." }
  & $VenvPython scripts/site/build_peaks.py
  if ($LASTEXITCODE -ne 0) { throw "build_peaks failed (exit code $LASTEXITCODE)." }

  # The suite writes logs\test_report.txt (every check) and logs\test_failures.txt (failures only, ASCII).
  # On failure, copy the failures into this log; the first line names the first failing check.
  Write-Log "Running end-to-end test suite..."
  & $VenvPython tests/test_end_to_end.py
  if ($LASTEXITCODE -ne 0) {
    $code = $LASTEXITCODE
    $FailFile = Join-Path $LogDir "test_failures.txt"
    $first = "no failure list written; see logs\test_report.txt"
    if (Test-Path $FailFile) {
      $failLines = @(Get-Content $FailFile)
      if ($failLines.Count -gt 0) { $first = $failLines[0] }
      Write-Log "Failed checks (first 40 lines of logs\test_failures.txt):"
      $failLines | Select-Object -First 40 | ForEach-Object { Write-Log "  $_" }
    }
    throw "End-to-end tests failed (exit code $code): $first Pipeline stopped before commit."
  }

  # ---- Commit only if changed ----
  Write-Log "Checking for changes to commit..."
  git add -- $OutputPaths

  $diff = git diff --cached --name-only
  if (-not $diff) {
    Write-Log "No changes detected. Done."
    exit 0
  }

  Write-Log "Changes detected:"
  $diff | ForEach-Object { Write-Log "  $_" }

  $types = $SeasonType
  if ($PlayoffsBuilt) { $types = "$SeasonType + Playoffs" }
  $commitMsg = "Daily refresh: $Season ($types) - $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') CT"
  Write-Log "Committing..."
  git commit -m "$commitMsg" | Out-Null

  Write-Log "Pushing..."
  git push | Out-Null

  Write-Log "Push complete. Done."

  $masterCsv = Join-Path $RepoRoot "assets\data\league-table-combined.csv"
  $rowCount = (Get-Content $masterCsv).Count - 1
  $dateStr = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
  Send-Ntfy "BUCKETS Pipeline OK - $dateStr CT. $rowCount rows updated."
}
catch {
  Write-Log "ERROR: $($_.Exception.Message)"
  if ($RunStarted) {
    # Discard this run's uncommitted outputs (staged or not, new files too) so the next run can start
    Write-Log "Discarding this run's uncommitted outputs..."
    try {
      git reset -q -- $OutputPaths
      git checkout -q -- $OutputPaths
      git clean -fdq -- $OutputPaths
      $left = git status --porcelain
      if ($left) { Write-Log "WARN: working tree still not clean after discarding outputs:"; $left | ForEach-Object { Write-Log "  $_" } }
    } catch {
      Write-Log "WARN: could not discard outputs: $($_.Exception.Message)"
    }
  }
  Send-Ntfy "BUCKETS Pipeline FAILED: $($_.Exception.Message)"
  exit 1
}
finally {
  if (Test-Path $LockFile) { Remove-Item $LockFile -Force }
  Write-Log "=== Update finished ==="
}
