# Diagnostic: On-Ball rORTG Baseline Components by Season

## Goal

Show why the league-wide median on-ball rORTG is significantly negative (~-5 to -10). Print a table by season breaking down the components so we can confirm it's structural (on-ball scoring PPP is below the HC PPP baseline) rather than a bug.

## What to show

One row per season (2013-14 through 2025-26), with these columns:

| Column | Source | Description |
|--------|--------|-------------|
| CTG_HC_PPP | Pipeline config | League avg half-court PPP (the baseline) |
| ISO Scoring PPP | Playtype data | `SUM(PTS) / SUM(Scoring Plays)` for Isolation |
| PNRBH Scoring PPP | Playtype data | `SUM(PTS) / SUM(Scoring Plays)` for PNR Ball Handler |
| PostUp Scoring PPP | Playtype data | `SUM(PTS) / SUM(Scoring Plays)` for Post-Up |
| Misc Scoring PPP | Playtype data | `SUM(PTS) / SUM(Scoring Plays)` for Misc |
| OB Scoring PPP (wtd) | Computed | Weighted average of the 4 above, weighted by Scoring Plays |
| HC Playmaking PPPA | Passing data | `LG_AVG_PPPA` = `SUM(Playmaking Pts) / SUM(Playmaking Plays ex TOV)` |
| Lg Avg OB TOV rate | Computed | On-ball turnover rate (from pipeline) |
| CTG_TOV_PENALTY | Pipeline config | `= -CTG_OREB_PCT * CTG_PUTBACK_PPP` |
| TOV drag per play | Computed | `= Lg Avg OB TOV rate * CTG_TOV_PENALTY` |

## Expected result

Every on-ball scoring playtype PPP should be BELOW CTG_HC_PPP. This is the structural reason the median on-ball rORTG is negative: the baseline is set at full half-court efficiency, which includes high-efficiency off-ball plays (cuts, spot-ups, roll finishes). On-ball scoring is less efficient than that average, so PAB is negative for the average on-ball player.

HC Playmaking PPPA should be positive (good passers generate above-baseline points), partially offsetting the negative scoring rORTG — but not enough to pull the blended on-ball rORTG to zero.

## Data sources

Claude Code: inspect the repo to find where these values live. Likely locations:

- **CTG constants** (`CTG_HC_PPP`, `CTG_OREB_PCT`, `CTG_PUTBACK_PPP`): `scripts/calculate/config.py` or a config dict, one set of values per season
- **Playtype scoring PPP**: recompute from raw playtype data. Look for playtype parquets in `assets/data/raw/<season>/regular/` or staging data in `assets/data/staging/`. Each playtype file has PTS, Scoring Plays (or the inputs to compute them: Poss, TOV Freq%, ScoringShareOfTOV)
- **LG_AVG_PPPA**: may be stored in config or recomputable from passing data. Look in config.py or compute from passing endpoint data
- **Lg Avg OB TOV rate**: computed during the pipeline (Phase 3a). May be logged or recomputable from staging data

If per-playtype PTS and Scoring Plays aren't directly available, they can be recomputed:
```python
TOV_Total = round(TOV_Freq_Pct / 100 * Poss)
Scoring_TOVs = round(TOV_Total * ScoringShareOfTOV)
Scoring_Plays = Poss - TOV_Total + Scoring_TOVs
tab_avg_scoring_ppp = SUM(PTS) / SUM(Scoring_Plays)
```

## Output

- Print the table to console
- Save as `scripts/analysis/onball_rortg_baseline_diagnostic.csv`
- No figures needed — just the table

## Script location

```
scripts/analysis/onball_rortg_baseline_diagnostic.py
```

This is a one-time diagnostic. It does not modify any pipeline code.
