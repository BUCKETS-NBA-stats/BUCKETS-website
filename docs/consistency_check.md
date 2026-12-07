# Consistency check

Working notes on `docs/methodology_explainer.md` (the published methodology); not published. Numbers are from 2024-25 unless noted.

For each rule below, we handle one part of the system differently from the rest. The test for each is whether it's the same principle applied to a different situation (keep it) or a different principle (change it).

| | Rule that differs | Verdict | Size |
|---|---|---|---|
| A | We value extra off-ball plays against an average on-ball play, and extra on-ball plays against the weakest on-ball options | Same principle, different situations. **Keep** | The on-ball volume part ranges from −0.7 to +0.6 per 75 |
| B | We expect the same number of on-ball plays for every position | Same principle, different situation. **Keep** | — |
| C | We judge every on-ball play against one average for all on-ball plays, rather than one per play type | Same principle, different situation. **Keep** | Passing +2.0, scoring −2.1 points per team game |
| D | For extra off-ball and transition plays due to the player, we expect the on-ball turnover rate rather than the play type's own | Same principle as for points. **Keep** | — |
| E | Passer and shooter can both claim the same advantage | No sign of it in team totals. **Keep** | Team rPC moves 0.85 per point of team scoring |
| F | We pad passing but not scoring | Same principle. **Keep** | — |
| G | We use xFG only from 2025-26 on | Same measures, better baselines where the data exists. **Keep**; recheck after 2026-27 | Padding typical 0.07 rPC/75; passer/shooter split 0.03 |
| H | We estimate transition passing quality and the half-court/transition split | Data limits. **Keep and document** | — |
| I | We count off-ball passing as on-ball | Data limit; no clean split in NBA.com data. **Acknowledge as a weakness** | Bigs and connectors |

## A. Different counterfactuals for off-ball and on-ball

**The rule that differs.** We value extra off-ball and transition plays against an average on-ball play. We value extra on-ball plays against the least efficient on-ball options first, rising toward the on-ball average at high volume.

| How much we lower the baseline for one play above expected | |
|---|---|
| On-ball | 0.05 at the equal share, 0.03 at 20 plays per 75, 0.01 at 30, none from about 37 |
| Cut | 0.26 |
| Spot-up | 0.08 |
| Handoff | 0.00 |

**Same principle, different situations. Keep.** In both, we ask what would have happened with a random player in his place, but a player's volume changes different things:

- **Off-ball and transition: he changes the size of the on-ball pie.** A player who creates more of these chances leaves his team fewer on-ball plays; one who creates fewer leaves more. Every on-ball player's share shrinks or grows a little, so the plays affected are average on-ball plays.
- **On-ball: he changes his share of the pie.** The amount of on-ball play is about fixed. A player who takes more pushes out other players' plays, and a smart team pushes out its weakest options first. A player who takes less leaves plays that the team gives to its best remaining options.

**It's replacement-like for each extra on-ball play, not in total.** We judge each extra on-ball play against a below-average option, but the volume part nets to zero across the league (section 2.2).

## B. Expected on-ball plays are the same for every position

We estimate expected off-ball plays from position. For expected on-ball plays, we use one number for everyone.

**Same principle, different situation.** With expected plays, we want to capture what a player gets from his role regardless of skill.

- **Off the ball,** position is a fair stand-in. Where a player stands, and so which chances he gets, depends mostly on his size.
- **On the ball,** position is largely defined by who handles the ball. Basketball-Reference calls a player a point guard partly because he has the ball. If we adjusted for position, we would erase the on-ball creation we're trying to measure. For the same reason, we don't use a player's own play-type mix for off-ball expected plays.

**Keep.**

Because we set the equal share at the league's on-ball plays per 75 possessions, expected plays add up to actual plays across the league, as for off-ball.

## C. The on-ball baseline

**The rule:** we judge every on-ball play, scoring or passing, against the league average for all on-ball plays, while each off-ball play type has its own average. On-ball play types are fungible ways of attacking a set defense, so the situation is having the ball in the half court, not the play type, and a random player in his place would have produced an average on-ball play. That way we also put scoring and passing on the same baseline, in line with principle 1.

The on-ball play types differ a lot. In 2024-25, before the turnover charge:

| | Points per play | Plays per team game |
|---|---|---|
| Isolation | 0.97 | 7.1 |
| Pick-and-roll ball handler | 0.98 | 16.0 |
| Post-up | 1.06 | 3.4 |
| Miscellaneous | 0.69 | 3.9 |
| Half-court passing | 1.07 | 44.9 |
| **All on-ball plays (the baseline)** | **1.02** | **75.3** |

**Same principle, different situation. Keep.**

**What remains.** On-ball plays net to zero across the league, but an average passer still comes out ahead of an average scorer: on-ball scoring −2.1 points per team game against the baseline, half-court passing +2.0.

Part of the reason is how we count: a pass and the shot after it are the same possession, and we count it once for the passer and once for the shooter. In item E we check whether that adds up to more than the team actually scored.

## D. Expected turnovers

**The rule:** we split turnovers the same way as points. Each off-ball play type and transition expects its own league rate, and all on-ball plays share one rate. In 2024-25, per scoring or passing play:

| Play type | Turnover rate |
|---|---|
| Spot-up | 2.6% |
| Cut | 3.0% |
| Off-screen | 3.7% |
| Roll and pop | 4.1% |
| Putbacks | 4.4% |
| Handoff | 5.2% |
| Transition | 8.5% |
| Isolation | 5.1% |
| Pick-and-roll ball handler | 7.5% |
| Post-up | 7.1% |
| Miscellaneous | 39.8% |
| Half-court passing | 12.5% |
| **All on-ball plays** | **11.9%** |

So each category nets to zero across the league on points and turnovers together.

The one exception: for extra off-ball and transition plays due to the player, we expect the on-ball rate, because we compare those plays with the on-ball plays they displaced. An extra spot-up gets credit for the turnovers the on-ball play it replaced would have had. **Same principle as for points. Keep.**

## E. Passer and shooter can both claim the same advantage

A spot-up after a pass:

- **The passer's** rPC includes the gap between that shot and the on-ball baseline.
- **The shooter,** if he's above his expected spot-up volume, also has his baseline lowered: we treat the extra spot-ups due to him as replacing an average on-ball play.

So we may be counting some advantages more than once. To check, we add up player rPC by team and compare it with the team's points above the league average for its possessions, over 390 team-seasons from 2013-14 to 2025-26:

- **Level:** across the league, player rPC adds up to within 0.13 points per 100 team possessions of zero in every season.
- **Spread:** team rPC moves 0.85 points for each point of team scoring above average (correlation 0.77). If we counted advantages twice, team rPC would spread teams out more than their scoring does, with a slope above 1.

**No sign of double counting. Keep.** Team rPC moves a little less than team scoring: some of what separates teams' offenses doesn't show up in rPC.

## F. Passing is padded, scoring isn't

**Same principle.** We remove luck only where the result depends on someone other than the player. A passer doesn't control whether teammates make shots. A scorer's makes and misses are his own. **Keep.**

## G. xFG only from 2025-26 on

From 2025-26 on, we pad passing toward each passer's own shot quality, and split the quality of shots after a pass between passer and shooter. For earlier seasons, we pad toward the league average and judge the shooter against the play-type average.

**Same measures, better baselines where the data exists.** Points per passing play and points per scoring play mean the same thing in every season. Only the baselines differ, and only where the data exists. Typical differences: 0.07 rPC/75 for the padding, 0.03 for the split. **Keep**, and recheck the amount of padding and the split at the end of 2026-27, the first full season pair.

## H. Data limits

These are simplifications we make because of the data, not different principles:

- **Transition passing quality.** We assume it's the same multiple of the passer's half-court quality as the league ratio.
- **The half-court/transition split of passing plays.** We estimate it with a regression.

**Keep, and document.**

## I. Off-ball passing counts as on-ball

For transition and on-ball, we count scoring and passing plays; for off-ball, scoring plays only. We treat every half-court pass as an on-ball play, including a roll man's short-roll pass, a handoff, and a swing pass from a spot-up shooter.

**This is a data limit, but a real weakness.** By principle 1, passes made out of off-ball situations belong with off-ball plays, judged against what a random player in that role would pass. Instead we judge them as on-ball plays and count them toward on-ball plays absorbed, so we lower the passer's on-ball baseline. The players most affected are bigs and connectors whose passing comes out of short rolls and handoffs, such as Draymond Green and Domantas Sabonis.

**What we checked (2024-25):**

- **Passes out of drives, post touches, elbow touches and paint touches.** NBA.com tracking reports passes and assists for each of these. Together they account for only 34% of assists, three quarters of them from drives.
  - The share is about the same for clear on-ball creators (Trae Young 0.33, Luka Doncic 0.32) as for connectors (Draymond Green 0.32, Sabonis 0.31).
  - NBA.com doesn't tag pick-and-roll passes without a drive at all.
  - So we can't use it to separate on-ball passing from off-ball passing.
- **The passing dashboard** has no split by dribbles or touch time.
- **Play-by-play from 2025-26 on** includes the passer on made shots, but not what he was doing when he passed.

**The remaining option** is to estimate each player's split from his touch profile: dribbles and seconds per touch. For example, Draymond Green averages 1.0 dribbles per touch and Trae Young 4.8. That would be a modeled split, like the half-court/transition split of passing, with no direct data to check it against.

**Recommendation:** acknowledge this as a known weakness for now. Revisit if we find a source that tags passes by dribbles or touch time.

## Suggested order

1. **G:** recheck the amount of shot-quality padding and the passer/shooter split at the end of 2026-27.
2. **I:** revisit if we find a data source that tags passes by dribbles or touch time.
