# How BUCKETS works

Three parts:

1. **Short version.** What BUCKETS measures and the two principles behind it.
2. **Long version.** How we put each principle into practice.
3. **Consistency check.** Places where we apply a different rule in one part of the system than in the rest. For each one, we ask: is it the same principle applied to a different situation, or a different principle?

Numbers are from 2024-25 unless noted.

---

## 1. Short version

BUCKETS measures how well NBA players create offensive advantages and help their teams cash them in. It's driven by two principles:

**Principle 1: measure scoring and passing together.** Once a player has created an advantage, the best way to cash it in may be to shoot or to pass, depending on how the defense reacts. The best offensive players blend both. To account for this, we must measure scoring and passing in the same units, against the same baselines, and add them together.

**Principle 2: measure every advantage against what would have happened otherwise.** The natural flow of a game produces some good shot chances and some poor ones, so scoring 1.0 points per play is very good in some situations and poor in others. To measure the advantage a player created on a given play, we have to estimate what would have happened instead with a random player in their place.

**How the numbers are built.** For every play a player finishes or sets up, we build a baseline. The baseline is our best estimate of how efficiently the team would have used that possession otherwise, given the type of play and the player's role. Points created (PC) are the points a player scored or set up. Relative points created (rPC) is the difference between those points and that baseline, summed up across all plays:

```
rPC = plays × (net points per play − baseline points per play)
```

We add up rPC across all of a player's plays, scoring and passing, for Total rPC, and show it per game, per 36 minutes and per 75 possessions. rORTG is rPC per 100 plays.

---

## 2. Long version

### 2.1 Principle 1: measure scoring and passing together

**Principles.**

- **We consider scoring and passing together.** Both are ways to cash in an advantage, so we measure them in the same units, in the same categories, against the same baselines, and add them up.
- **We count all the points generated,** free throws included.
- **We count all the plays it took to get there:** makes, misses, free-throw trips and turnovers.
- **We credit the player for what he can control.** A scorer controls his own makes and misses. A passer controls how good a shot he sets up, but not whether his teammate makes it.

**Method.**

**Scoring** is straightforward to measure.

- **Plays:** his shots, free-throw trips and turnovers while trying to score. NBA.com reports these as possessions in its play-type data. We take out his bad-pass turnovers (using PBPStats' split of his turnovers), because we count those as passing plays.
- **Points:** every point he scored, free throws included, from the same data.
- **Turnover charge:** turnovers and misses both generate zero points, but turnovers are worse because the offense can rebound a miss. So for each turnover we subtract the expected value of an offensive rebound: the league's offensive rebound rate × putback points per play, about 0.31 points.

**Passing** takes more work. NBA.com doesn't report passing plays and points the way we want them, so we estimate them.

- **Plays:**

| What we want | What we use |
|---|---|
| Passes followed by a shot | Potential assists: passes followed by a shot within one dribble. This matches the NBA's definition of potential assist. |
| Passes followed by free throws | Free-throw assists × 0.2: the estimated share with no shot attempt. The NBA's definition of free-throw assists includes and-1s, which are already counted as potential assists. To avoid double counting, we only want to add in the free-throw assists that aren't and-1s. We estimate that at 20% of free-throw assists. |
| Passes that were turned over | Bad-pass turnovers (PBPStats). |

- **Points:**

| What we want | What we use |
|---|---|
| Points on shots after his passes | Points created by his assists, scaled down. Potential assists are defined as shots within one dribble, whereas scorekeepers can credit assists after multiple dribbles. To keep our definitions consistent, we scale down assisted points by the league-wide share of assists that season that came on shots within one dribble (from NBA.com's tracking shot data). We then adjust this for teammates' shooting luck (below). |
| Points on free throws after his passes | 1.7 per free-throw assist. A free-throw assist is a pass to a teammate who was fouled and made at least one free throw. To avoid crediting or penalizing a passer for his teammate's free-throw shooting, we use the league-wide average value of these trips. |

- **Turnover charge:** the same 0.31 points per bad-pass turnover as for scoring.
- **Half court vs transition.** NBA.com doesn't split passing by situation. We split a passer's plays between the two with a regression, and assume his transition passes are the same multiple of his half-court quality as the league's transition-to-half-court ratio.

**What the player can control.** A passer controls how good a shot he sets up, not whether it goes in. So we pull his points per passing play (turnovers left out) toward an estimate of the shot quality he created, by adding extra plays at that estimate (padding):

- **From 2025-26 on:** 600 plays at his own shot-quality estimate: the expected value of the shots after his passes, from NBA.com's expected-make probability (xFG) on each shot.
- **Before 2025-26:** without that shot data, 400 plays at the league average.
- This level of padding is reasonably predictive, but imperfect. If we had access to better passing quality data, that would improve our estimates.

We don't pad scoring: a scorer's makes and misses are his own.

**Splitting shot quality between passer and shooter (from 2025-26 on).** We fit a model that assesses how much the shooter vs the passer drives the quality of the shot, and distribute the credit accordingly. (Generally it's 90% the shooter, 10% the passer).

**Example: Tyrese Haliburton (2024-25).**

- **Scoring.** He scored about 1,137 points on 1,000 shots and about 184 points on free throws (81 trips without a shot, plus and-1s), and committed 43 turnovers while trying to score. That's a total of 1,321 points on 1,124 scoring plays (1,000 + 81 + 43), or 1.18 per play.
- **Passing.** Teammates took 1,152 shots within one dribble of his passes and scored 1,415 points on them (his assist points, scaled down to shots within one dribble). He had 59 free-throw assists, worth 1.7 × 59 = 100 points; 12 of them (0.2 × 59) came without a shot, so they add 12 plays. He committed 76 bad-pass turnovers. That's a total of 1,515 points on 1,240 passing plays (1,152 + 12 + 76), or 1.22 per play.
- **Together:** 2,836 points on 2,364 plays (1,124 + 1,240), or 1.20 per play before the turnover charge.
- **Teammates' shooting luck.** With turnovers left out, his passing comes to 1,515 points on 1,164 plays, or 1.30 per play. 2024-25 is before the xFG data, so we pad toward the league average: (1,515 + 400 × 1.25) / (1,164 + 400) = 1.29 per play. We use 1.29 in place of 1.30.

### 2.2 Principle 2: measure every advantage against what would have happened otherwise

For each player, we start the baseline at what a random player scores on this kind of play. Then we ask which other possessions he displaced by taking on more or less volume than a random player would have, and which he left in place. That differs between two kinds of plays:

- **Off-ball and transition:** a player who creates more of these displaces half-court on-ball attempts. A player who creates fewer leaves those attempts in place.
- **On-ball:** the total is fixed. A player who takes more displaces his teammates' weakest on-ball plays. A player who takes fewer leaves plays for his teammates to absorb.

#### Off-ball and transition

Off-ball plays are spot-up, off-screen, handoff, roll and pop, cut and putbacks. Transition includes transition scoring and transition passing.

**Principles.**

- **These plays are better than the alternative.** A possession that doesn't become an off-ball or transition chance becomes a half-court on-ball attempt. After the turnover charge, off-ball and transition averages range from 0.99 (handoffs) to 1.33 (cuts), against 0.98 for an on-ball play.
- **He gets some of them from his role anyway.** A shooting guard gets spot-ups and a center gets putbacks and rolls. A random player in the same role, on the same team, would have gotten those too.
- **A player can create more of them, or fewer.** By moving without the ball, crashing the glass and running the floor, a player turns half-court attempts into these better chances.
- **So we judge his extra plays against the on-ball plays he replaced with them,** and his missing plays against the better chances a random player would have created instead.

**Method.**

We build the baseline in three steps:

1. We first value every play he had at the play-type average.
2. We then compare his plays with the expected plays for his role, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play due to him, we use the on-ball average instead of the play-type average, since an on-ball play is what the play displaced. For each missing play due to him, we add the gap between the play-type average and the on-ball average.

- **Expected plays.** We estimate them from the player's position (Basketball-Reference's lineup-based estimate, from 1 for a pure point guard to 5 for a pure center) and possessions, counting only the possessions that NBA.com's play-type data records. For transition, we count scoring and passing plays. We scale them so they add up to actual plays across the league.
- **Fraction due to the player.** Some extra plays come from the team environment, not the player. We estimate the fraction by comparing players who change teams with players who stay.

| Play type | Fraction of extra plays due to the player | Expected value added per extra play, from displacing an on-ball play |
|---|---|---|
| Cut | 0.75 | 0.26 |
| Transition | 0.80 | 0.16 |
| Putbacks | 0.90 | 0.13 |
| Roll and pop | 0.53 | 0.08 |
| Spot-up | 0.79 | 0.08 |
| Off-screen | 0.65 | 0.03 |
| Handoff | 0.57 | 0.00 |

The expected value added per extra play is the fraction due to the player × (play-type average − on-ball average), both after the turnover charge. We lower his baseline by this amount for each play above expected, and raise it by this amount for each play below.

- **Missing rows.** How we handle play types missing from NBA.com's data is in the appendix.
- **Passing.** We include passing in transition but not in off-ball, because we can't separate off-ball passes from on-ball passes in NBA.com's data (section 3, item I).

**Example: a shooter with 400 spot-ups against 250 expected (2024-25).** After the turnover charge, the league average is 1.079 for a spot-up (1.087 points, 2.6% turnovers) and 0.983 for an on-ball play. Of his 150 extra spot-ups, 79% are due to him.

| | Plays | Net points per play | Baseline points |
|---|---|---|---|
| Expected for his role | 250 | 1.079 | 270 |
| Extra, due to the team environment | 31 | 1.079 | 33 |
| Extra, due to him: replaced on-ball plays | 119 | 0.983 | 117 |
| **Total** | **400** | **1.05** | **420** |

**Example: a center with 40 transition plays against 120 expected (2024-25).** After the turnover charge, the league average is 1.187 for transition (1.213 points, 8.5% turnovers) and 0.983 for an on-ball play. Of his 80 missing transition plays, 80% are due to him.

| | Plays | Net points per play | Baseline points |
|---|---|---|---|
| His transition plays | 40 | 1.187 | 47.5 |
| Missing, due to the team environment: a random player on his team wouldn't have had these either | 16 | — | — |
| Missing, due to him: on-ball plays the team ran instead | 64 | 0.203 expected value lost on each (1.187 − 0.983) | 13.0 |
| **Total** | **120 expected** | **1.51 per play he had** | **60.5** |

We judge his 40 transition plays against 60.5 points: the transition average on the plays he had, plus what the team lost on the chances he didn't create.

#### On-ball

On-ball plays are isolation, pick-and-roll ball handler, post-up, miscellaneous and half-court passing.

**Principles.**

- **Someone has to create against a set defense.** Not every possession can be off-ball or transition. Teams keep these to a minimum, but what's left, about 75–80 on-ball plays a game, someone has to absorb.
- **On-ball play types are fungible.** Isolations, pick-and-rolls, post-ups and passes are different ways of attacking a set defense. Different teams choose different mixes, but the total amount of on-ball play is quite consistent across teams. So we start every on-ball play, scoring or passing, at the league average for all on-ball plays: 0.98 after the turnover charge.
- **Someone has to absorb that volume.** With five random players on the floor, we would assume each takes an equal share.
- **A player who takes more or less than his share changes who else gets the ball.** We assume teams are smart. When a player takes more, the team displaces its worst on-ball options first. When he takes less, the team fills in with its best remaining alternatives first. We judge his plays against the possessions of the players he displaced, or of the players who filled in for him.

**Method.**

We build the baseline in three steps:

1. We first value every play he had at the on-ball average.
2. We then compare his plays with the expected plays, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play due to him, we use the value of the play it displaced instead of the on-ball average. For each missing play due to him, we add the gap between the on-ball average and the play a teammate took in his place.

- **Expected plays.** We start from a baseline that each player on the court carries an equal one-fifth share of the league average on-ball load. That works out to 11.45 on-ball plays per 75 possessions.
- **Fraction due to the player.** When a player has more or less volume than that baseline, part of that is due to his skill and play, and part to the other options the team does (or doesn't) have. As with off-ball, we estimate this fraction by comparing players who change teams with players who stay: 93% of the gap is due to the player.
- **Value of the displaced plays.** We line up on-ball player-seasons from least to most efficient (with luck removed) and assume a team displaces its least efficient options first. Of a team's 57 on-ball plays per 75 (5 × 11.45), the 5th is worth 0.90, the 11th 0.93 and the 30th 0.97; the 37th is about at the on-ball average. (We add the same small amount per possession to every player, 0.06 per 75 in 2024-25, so the volume part nets to zero across the league.)
- **Missing rows.** As for off-ball (appendix).

The volume part is part of the on-ball baseline. We spread it across his on-ball scoring and passing plays, so Scoring rPC + Playmaking rPC = Total rPC.

**Example: Trae Young, 33.7 on-ball plays per 75 (2024-25).** Of his 22.3 extra plays, 93% are due to him.

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| Expected: equal share | 11.45 | 0.983 | 11.26 |
| Extra, due to the team environment | 1.56 | 0.983 | 1.53 |
| Extra, due to him: plays taken from the weakest options | 20.71 | 0.956 (rising from 0.933 to 0.974) | 19.79 |
| Netting to zero: the same for every player | — | — | −0.06 |
| **Total** | **33.72** | **0.964** | **32.52** |

**Example: Derrick Jones Jr., 2.4 on-ball plays per 75 (2024-25).** Of his 9.1 missing plays, 93% are due to him.

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| His on-ball plays | 2.36 | 0.983 | 2.32 |
| Missing, due to the team environment: a random player on his team wouldn't have had these either | 0.64 | — | — |
| Missing, due to him: plays his teammates took in his place | 8.45 | 0.075 expected value lost on each (0.983 − 0.908) | 0.64 |
| Netting to zero: the same for every player | — | — | −0.06 |
| **Total** | **11.45 expected** | **1.226 per play he had** | **2.90** |

So the heaviest creators have the lowest baselines per play and low-usage players the highest.

#### Turnovers in the baseline

A random player commits turnovers too, so every baseline includes the turnover charge at the rate he would have committed them:

- **Off-ball and transition plays:** the league average for the play type, for example 2.6% for spot-ups and 8.5% for transition.
- **On-ball plays:** the league average for all on-ball plays (11.9%).
- **Extra off-ball and transition plays due to the player:** the on-ball rate, since we compare those with on-ball plays.

We count the league rates the same way as a player's own: turnovers while trying to score, with bad passes counted as passing plays.


---

## 3. Consistency check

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

### A. Different counterfactuals for off-ball and on-ball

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

### B. Expected on-ball plays are the same for every position

We estimate expected off-ball plays from position. For expected on-ball plays, we use one number for everyone.

**Same principle, different situation.** With expected plays, we want to capture what a player gets from his role regardless of skill.

- **Off the ball,** position is a fair stand-in. Where a player stands, and so which chances he gets, depends mostly on his size.
- **On the ball,** position is largely defined by who handles the ball. Basketball-Reference calls a player a point guard partly because he has the ball. If we adjusted for position, we would erase the on-ball creation we're trying to measure. For the same reason, we don't use a player's own play-type mix for off-ball expected plays.

**Keep.**

Because we set the equal share at the league's on-ball plays per 75 possessions, expected plays add up to actual plays across the league, as for off-ball.

### C. The on-ball baseline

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

### D. Expected turnovers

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

### E. Passer and shooter can both claim the same advantage

A spot-up after a pass:

- **The passer's** rPC includes the gap between that shot and the on-ball baseline.
- **The shooter,** if he's above his expected spot-up volume, also has his baseline lowered: we treat the extra spot-ups due to him as replacing an average on-ball play.

So we may be counting some advantages more than once. To check, we add up player rPC by team and compare it with the team's points above the league average for its possessions, over 390 team-seasons from 2013-14 to 2025-26:

- **Level:** across the league, player rPC adds up to within 0.13 points per 100 team possessions of zero in every season.
- **Spread:** team rPC moves 0.85 points for each point of team scoring above average (correlation 0.77). If we counted advantages twice, team rPC would spread teams out more than their scoring does, with a slope above 1.

**No sign of double counting. Keep.** Team rPC moves a little less than team scoring: some of what separates teams' offenses doesn't show up in rPC.

### F. Passing is padded, scoring isn't

**Same principle.** We remove luck only where the result depends on someone other than the player. A passer doesn't control whether teammates make shots. A scorer's makes and misses are his own. **Keep.**

### G. xFG only from 2025-26 on

From 2025-26 on, we pad passing toward each passer's own shot quality, and split the quality of shots after a pass between passer and shooter. For earlier seasons, we pad toward the league average and judge the shooter against the play-type average.

**Same measures, better baselines where the data exists.** Points per passing play and points per scoring play mean the same thing in every season. Only the baselines differ, and only where the data exists. Typical differences: 0.07 rPC/75 for the padding, 0.03 for the split. **Keep**, and recheck the amount of padding and the split at the end of 2026-27, the first full season pair.

### H. Data limits

These are simplifications we make because of the data, not different principles:

- **Transition passing quality.** We assume it's the same multiple of the passer's half-court quality as the league ratio.
- **The half-court/transition split of passing plays.** We estimate it with a regression.

**Keep, and document.**

### I. Off-ball passing counts as on-ball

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

### Suggested order

1. **G:** recheck the amount of shot-quality padding and the passer/shooter split at the end of 2026-27.
2. **I:** revisit if we find a data source that tags passes by dribbles or touch time.

---

## Appendix: missing play-type rows

NBA.com drops a player's row for a play type he ran fewer than 10 times.

- **Normally, we count a missing row as zero plays.** He still has expected plays for that play type, so we judge it as plays below expected.
- **The exception is when the data has a visible hole:** he was expected to run 20 or more of those plays, and his box score has at least that many possessions missing from the play-type data. Then we treat the row as unknown, with no expected plays.

For on-ball, we apply the rule to his on-ball scoring rows (isolation, pick-and-roll ball handler, post-up and miscellaneous) together. With no row in any of them, he has zero on-ball scoring plays, unless he was expected to run 20 or more of them and his box score has at least that many possessions missing from the play-type data.
