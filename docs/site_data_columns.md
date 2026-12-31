# Where the website's stat columns come from

The stat tables show the columns of `assets/data/league-table-combined.csv` and
`assets/data/shot-chart-combined.csv`, but the pages load copies made by
`scripts/site/build_site_data.py`, with every number rounded to the digits the tables show:

- League, Team: `assets/data/site/{season}.csv`, the season shown
- Player Snapshot: the same, plus `assets/data/site/{season}-shots.csv`, whose columns it adds to
  the matching row (same Player, Year, Season type and Tm)
- Player Career, All-time leaders: `assets/data/league-table-site.csv`, every season
- Menus: `assets/data/site/index.json`, the seasons and each player's seasons with 600+ possessions
- All-time peaks: `assets/data/all-time-peaks.csv` (`scripts/site/build_peaks.py`), with each
  player's best span of seasons worked out for each season type and span

The column definitions are in `assets/js/stat-tables.js`. The site shows some columns under other names than the CSV's: rORTG, rTS, rPE, rTOV and rPlays as cORTG, cTS, cPassEff, cTOV% and cPlays. Every stat the site shows comes straight
from these files: the pages do no calculations of their own.

"Contexts" below means Total, On-ball, Off-ball, Space, Crash and Transition. "Parts"
means the scoring and the playmaking part of Total, On-ball and Transition. Columns marked
*per unit* have /g, /36 and /75 versions, and the Units menu picks one.

## Main CSV (`league-table-combined.csv`)

| What the site shows | CSV column(s) | Where |
|---|---|---|
| rPC (*per unit*) | `{context} rPC/g`, `{part} rPC/g` (`Scoring`, `Playmaking`, `On-ball Scoring`, `Transition Playmaking`, …) | All views; Snapshot summary and Off-ball tables |
| PC (*per unit*) | `{context} PC/g`, `{part} PC/g` | Same |
| cORTG | `{context} rORTG`, `{part} rORTG` | Same |
| cUSG% | `{context} creation usage`, `{part} creation usage` | Same. For Space and Crash it's hidden in the Off-ball view to save space. |
| Drivers: cPlays (*per unit*), cTS, cPassEff, cTOV% | `{context} rPlays/g`, `{context} rTS`, `{context} rPE`, `{context} rTOV` | Overall and each context's view; Snapshot contexts table. cTS only where the context has shots, cPassEff only where it has passes |
| Score rPC and Pass rPC (*per unit*) | `Scoring rPC/g`, `Playmaking rPC/g`, `On-ball Scoring rPC/g`, `On-ball Playmaking rPC/g`, `Transition Scoring rPC/g`, `Transition Playmaking rPC/g` | Overall, On-ball and Transition views |
| Playmaking % | `% Playmaking`, `On-ball playmaking ratio`, `Transition playmaking ratio` | Overall, On-ball and Transition views; Snapshot |
| On-ball Share | `On-ball share` | On-ball view; Snapshot |
| Pts, TOV, Plays (*per unit*) | `{context} Points/g`, `{context} Turnovers/g`, `{context} Plays/g` | On-ball and Transition views; Snapshot |
| Ast (*per unit*) | `On-ball Assists/g`, `Transition Assists/g` | Same |
| TS% | `{context} TS%` | Snapshot On-ball, Off-ball and Transition tables (in the Box score group) |
| Shot chart eFG%, for each context other than Total: over all shots, and by distance | `{context} eFG%`, `{context} {distance} eFG%` | Snapshot shot chart |
| G, possessions, team, season | `Games`, `Possessions`, `Tm`, `Teams`, `Year` | Lead columns; Snapshot header |

## Shot chart file (`shot-chart-combined.csv`)

Used only by the Player Snapshot's shot chart. Values are season totals, and FGA is
rounded to whole shots on the page. The Total columns (all distances) come from the box score for
the Total row and from the play-type totals for the rest. By distance, Total is the player's real
shots; the other contexts and the play types are the pipeline's estimates.

| What the site shows | Column(s) | Rows |
|---|---|---|
| Total FGA | `{context} FGA`, `{play type} FGA` | Every row |
| Total eFG% | `Total eFG%`, `{play type} eFG%` | Overall and play-type rows (the other context rows use the main CSV) |
| FGA by distance | `{context} {distance} FGA`, `{play type} {distance} FGA` | Every row |
| eFG% by distance, for each play type | `{play type} {distance} eFG%` | Play-type rows (context rows use the main CSV) |
| Catch & shoot %: the share of shots from that distance that were catch-and-shoot | `{context} 16 ft-3PT catch-and-shoot %`, `{context} 3PT catch-and-shoot %` | Context rows only; play-type rows leave it blank |

The play types are:
- On-ball: ISO, PnR ball handler, Post-up, Misc
- Space: Spot-up, Off-screen, Handoff, Pop
- Crash: Cut, Putbacks, Roll

Roll and Pop are NBA.com's Roll/Pop play type split by shot distance (rolls inside 10 ft, pops from
16 ft out, and 10-16 ft by catch-and-shoot or not; docs/calculation_spec.md, "Roll and Pop").

The estimate fixes some catch & shoot values. ISO, PnR ball handler and Misc never catch and
shoot, and Post-up never catches and shoots threes. So On-ball 3P catch & shoot % is always 0%.
Cut and Putback threes are all catch-and-shoot, so Crash 3P is always 100%. The page shows these
as they are.

## Colours

Each column's colour scale comes from player-seasons with 1,000+ possessions, across all seasons.
It runs from the column's 2nd to its 98th percentile, so a few extreme seasons don't wash out the
rest. Values beyond those get the end colour. The pipeline works them out
(`assets/data/site/colour-ranges.json`), so a page needs only the rows it shows.
