# Shot zones: starting table fitted to per-shot data

Generated 2026-12-09 by `scripts/analysis/fit_shot_zone_table.py`. Fitted on 2025-26, tested on 2026-27. The fit lowers the average over: assisted, unassisted. Kept as they are: transition.

Share of shots in the wrong zone, averaged over players (fast break: attempts; assisted and unassisted: makes). The Average column covers the groups the fit lowers.

| Table | Season | Fast break | Assisted | Unassisted | Average |
|---|---|---|---|---|---|
| Hand-built table | 2025-26 (fit) | 14.6% | 6.0% | 8.2% | 7.1% |
| Hand-built table | 2026-27 (test) | 16.8% | 8.2% | 9.8% | 9.0% |
| Flat table | 2025-26 (fit) | 23.9% | 7.0% | 9.2% | 8.1% |
| Flat table | 2026-27 (test) | 25.4% | 8.6% | 11.4% | 10.0% |
| Fitted table | 2025-26 (fit) | 12.5% | 5.4% | 6.9% | 6.1% |
| Fitted table | 2026-27 (test) | 14.9% | 7.7% | 9.3% | 8.5% |

## Two-point zone shares (0-3, 3-10, 10-16, 16 ft-3PT)

| Play type | Hand-built | Fitted |
|---|---|---|
| iso | 0.35, 0.25, 0.20, 0.20 | 0.21, 0.21, 0.29, 0.29 |
| prballhandler | 0.35, 0.30, 0.18, 0.17 | 0.32, 0.21, 0.26, 0.20 |
| postup | 0.30, 0.45, 0.18, 0.07 | 0.18, 0.14, 0.53, 0.14 |
| misc | 0.45, 0.25, 0.15, 0.15 | 0.31, 0.08, 0.50, 0.10 |
| prrollman | 0.65, 0.22, 0.08, 0.05 | 0.41, 0.24, 0.32, 0.03 |
| handoff | 0.40, 0.25, 0.17, 0.18 | 0.35, 0.15, 0.33, 0.18 |
| spotup | 0.25, 0.20, 0.25, 0.30 | 0.25, 0.12, 0.33, 0.30 |
| offscreen | 0.15, 0.20, 0.30, 0.35 | 0.17, 0.22, 0.22, 0.39 |
| cut | 0.80, 0.20, 0.00, 0.00 | 0.75, 0.25, 0.00, 0.00 |
| offrebound | 0.80, 0.20, 0.00, 0.00 | 0.86, 0.14, 0.00, 0.00 |
| transition | 0.65, 0.15, 0.10, 0.10 | 0.65, 0.15, 0.10, 0.10 |

```python
    "iso": ((0.21, 0.21, 0.29, 0.29), 0.00, 0.00),
    "prballhandler": ((0.32, 0.21, 0.26, 0.20), 0.00, 0.00),
    "postup": ((0.18, 0.14, 0.53, 0.14), 0.00, 0.00),
    "misc": ((0.31, 0.08, 0.50, 0.10), 0.00, 0.00),
    "prrollman": ((0.41, 0.24, 0.32, 0.03), 0.80, 0.95),
    "handoff": ((0.35, 0.15, 0.33, 0.18), 0.10, 0.35),
    "spotup": ((0.25, 0.12, 0.33, 0.30), 0.35, 0.92),
    "offscreen": ((0.17, 0.22, 0.22, 0.39), 0.35, 0.75),
    "cut": ((0.75, 0.25, 0.00, 0.00), 0.00, 1.00),
    "offrebound": ((0.86, 0.14, 0.00, 0.00), 0.00, 1.00),
    "transition": ((0.65, 0.15, 0.10, 0.10), 0.20, 0.60),
```
