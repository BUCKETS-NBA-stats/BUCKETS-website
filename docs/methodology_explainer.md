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

**How the numbers are built.** For every play a player finishes or sets up, we build a baseline. The baseline is our best estimate of how efficiently the team would have used that possession otherwise, given the type of play and the player's role. Points Created (PC) is the difference between the actual points that the player scored or set up and that baseline, summed up across all plays:

```
PC = plays × (net points per play − baseline points per play)
```

We add up PC across all of a player's plays, scoring and passing, for Total PC, and show it per game, per 36 minutes and per 75 possessions. rORTG is PC per 100 plays.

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

- **From 2025-26 on:** 600 plays at his own shot-quality estimate: the expected value of the shots after his passes, from NBA.com's expected-make probability (xFG) on each shot. We count a make with an xFG of 0.5 as two attempts of that quality, so misses are included, and leave out shots after a dribble move to match the one-dribble rule. We count any xFG below 0.40 as 0.40, add 50 makes at the league's shot quality to every passer's estimate, and scale the estimates so their league average equals the league's points per passing play.
- **Before 2025-26:** without that shot data, 400 plays at the league average.
- This level of padding is reasonably predictive, but imperfect. If we had access to better passing quality data, that would improve our estimates.

We don't adjust scoring this way: a scorer's makes and misses are his own.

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
- **Passing.** We include passing in transition but not in off-ball, because we can't separate off-ball passes from on-ball passes in NBA.com's data (section 3, item J).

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

- **Expected plays.** We start from a baseline that each player on the court carries an equal one-fifth share of the league average on-ball load. That works out to 11.3 on-ball plays per 75 possessions.
- **Fraction due to the player.** When a player has more or less volume than that baseline, part of that is due to his skill and play, and part to the other options the team does (or doesn't) have. As with off-ball, we estimate this fraction by comparing players who change teams with players who stay.
- **Value of the displaced plays.** We rank on-ball player-seasons from least to most efficient, with luck removed, and assume a team displaces its least efficient options first. The first displaced plays are worth well below the on-ball average. The value rises toward the on-ball average at very high volume.

On the site, we currently show the gap between this baseline and the on-ball average as its own column, Floor raising PC. It is part of the on-ball baseline (section 3, item K).

We haven't yet estimated the fraction or the value of displaced plays in these units, so the numbers in these examples are illustrative: a fraction of 0.8, and a displaced play worth 0.75 + 0.004 × n, where n is the player's on-ball plays per 75.

**Example: Trae Young, 33.7 on-ball plays per 75 (2024-25).** Of his 22.4 extra plays, 80% are due to him.

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| Expected: equal share | 11.3 | 0.98 | 11.1 |
| Extra, due to the team environment | 4.5 | 0.98 | 4.4 |
| Extra, due to him: plays taken from the weakest options | 17.9 | 0.85 (rising from 0.81 to 0.88) | 15.2 |
| **Total** | **33.7** | **0.91** | **30.7** |

**Example: a player with 4 on-ball plays per 75.** Of his 7.3 missing plays, 80% are due to him.

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| His on-ball plays | 4.0 | 0.98 | 3.9 |
| Missing, due to the team environment: a random player on his team wouldn't have had these either | 1.5 | — | — |
| Missing, due to him: plays his teammates took in his place | 5.8 | 0.21 expected value lost on each (0.98 − 0.78) | 1.2 |
| **Total** | **11.3 expected** | **1.28 per play he had** | **5.1** |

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
| A | We value extra off-ball plays against an average on-ball play, and extra on-ball plays against the weakest on-ball options | Same principle, different situations. **Keep**; re-estimate the on-ball curve | The on-ball volume part ranges from −1.4 to +2.6 per game |
| B | We expect the same number of on-ball plays for every position | Same principle, different situation. **Keep** | — |
| C | For on-ball plays, the code uses the higher of the play type's average and the half-court average | Decided: the on-ball average for every on-ball play. **Change the code** | On-ball PC −2.8 points per team game |
| D | We expect the on-ball turnover rate for off-ball play types | **Different principle.** Change it | Off-ball overstated by ~0.9 points per team game |
| E | We make no on-ball volume adjustment for a player with no on-ball row | **Different rule.** Change it | 36 of 431 qualified players |
| F | Passer and shooter can both claim the same advantage | Check in step 10 | Unknown |
| G | We pad passing but not scoring | Same principle. **Keep** | — |
| H | We use xFG padding only from 2025-26 on | Same measure, different padding target. **Keep**; recheck after 2026-27 | Typical 0.07 PC/75 |
| I | We estimate transition passing quality and the half-court/transition split | Data limits. **Keep and document** | — |
| J | We count off-ball passing as on-ball | Data limit; no clean split in NBA.com data. **Acknowledge as a weakness** | Bigs and connectors |
| K | We show part of the on-ball baseline as its own column, Floor raising PC | Presentation only. **Change the site** | Same as A |
| L | The code measures on-ball volume per game; everything else is per possession or season totals | **Different principle.** Change to per 75 possessions | Largest for low-minute players |
| M | We split off-ball volume between the player and his team environment, but not on-ball volume | **Different principle.** Change it | Unknown until estimated |

### A. Different counterfactuals for off-ball and on-ball

**The rule that differs.** We value extra off-ball and transition plays against an average on-ball play. We value extra on-ball plays against the least efficient on-ball options first, rising toward the on-ball average at very high volume.

| How much we lower the baseline for one play above expected | |
|---|---|
| On-ball | Most for the first extra plays, shrinking toward zero at very high volume |
| Cut | 0.26 |
| Spot-up | 0.08 |
| Handoff | 0.00 |

**Same principle, different situations. Keep.** In both, we ask what would have happened with a random player in his place, but a player's volume changes different things:

- **Off-ball and transition: he changes the size of the on-ball pie.** A player who creates more of these chances leaves his team fewer on-ball plays; one who creates fewer leaves more. Every on-ball player's share shrinks or grows a little, so the plays affected are average on-ball plays.
- **On-ball: he changes his share of the pie.** The amount of on-ball play is about fixed. A player who takes more pushes out other players' plays, and a smart team pushes out its weakest options first. A player who takes less leaves plays that the team gives to its best remaining options.

**It's replacement-like for each extra on-ball play, not in total.** The baseline equals the on-ball average at the expected volume, so the volume part nets to about zero across the league.

**The on-ball curve is probably too steep.** We built it by ranking player-seasons by measured on-ball rORTG. Measured rORTG includes small-sample luck, so the players at the bottom of the ranking look worse than they really are. As a result, the first displaced plays look worse, and the baseline for heavy creators is lower, than it should be. We estimated the off-ball fractions due to the player with this kind of noise removed, but never the on-ball curve. **Recommendation:** re-estimate it with the luck removed, in plays per 75 possessions (item L), together with the team-environment share (item M).

### B. Expected on-ball plays are the same for every position

We estimate expected off-ball plays from position. For expected on-ball plays, we use one number for everyone.

**Same principle, different situation.** With expected plays, we want to capture what a player gets from his role regardless of skill.

- **Off the ball,** position is a fair stand-in. Where a player stands, and so which chances he gets, depends mostly on his size.
- **On the ball,** position is largely defined by who handles the ball. Basketball-Reference calls a player a point guard partly because he has the ball. If we adjusted for position, we would erase the on-ball creation we're trying to measure. For the same reason, we don't use a player's own play-type mix for off-ball expected plays.

**Keep.**

Because we set the equal share at the league's on-ball plays per 75 possessions, expected plays add up to actual plays across the league, as for off-ball.

### C. The on-ball baseline

**The rule:** we judge every on-ball play, scoring or passing, against the league average for all on-ball plays. On-ball play types are fungible ways of attacking a set defense, so the situation is having the ball in the half court, not the play type, and a random player in his place would have produced an average on-ball play. That way we also put scoring and passing on the same baseline, in line with principle 1.

**We haven't made this change in the code yet.** For on-ball scoring, the code uses, per play type, the higher of its own average and the half-court average (0.978). For half-court passing, it uses the half-court average. Before the turnover charge:

| | Points per play | Plays per team game |
|---|---|---|
| Isolation | 0.97 | 7.1 |
| Pick-and-roll ball handler | 0.98 | 16.0 |
| Post-up | 1.06 | 3.4 |
| Miscellaneous | 0.69 | 3.9 |
| Half-court passing | 1.07 | 44.9 |
| **All on-ball plays (the baseline)** | **1.02** | **75.3** |

Moving to the on-ball average lowers on-ball PC by about 2.8 points per team game before turnovers: −0.9 for scoring and −1.9 for passing. Heavy on-ball players lose the most. **Change the code.**

**What remains after the change.** On-ball plays net to zero across the league, but an average passer still comes out ahead of an average scorer: on-ball scoring −2.2 points per team game against the baseline, half-court passing +2.2.

Part of the reason is how we count: a pass and the shot after it are the same possession, and we count it once for the passer and once for the shooter. In item F we check whether that adds up to more than the team actually scored.

### D. Expected turnovers

For every half-court play type, we expect turnovers at the on-ball rate (8.9%), but each play type's own rate differs a lot:

| Play type | Own turnover rate | League effect, points per team game |
|---|---|---|
| Spot-up | 2.6% | +0.46 |
| Cut | 3.0% | +0.13 |
| Off-screen | 3.7% | +0.06 |
| Roll and pop | 4.1% | +0.09 |
| Putbacks | 4.4% | +0.08 |
| Handoff | 5.2% | +0.06 |
| Isolation | 5.1% | +0.09 |
| Pick-and-roll ball handler | 7.5% | +0.11 |
| Post-up | 7.1% | +0.02 |
| Miscellaneous | 39.8% | −0.33 |
| Half-court passing | 12.5% | −0.51 |

**Off-ball: different principle.** A random player on spot-ups turns it over 2.6% of the time, not 8.9%. By expecting the on-ball rate, we give every average spot-up shooter a bonus of about 0.02 per spot-up. For transition, we already use its own rate. Together the off-ball play types gain about 0.9 points per team game.

**On-ball: right idea, wrong number.** Under item C, all on-ball plays are one situation, so one shared rate is the right expectation for scoring and passing alike, and on-ball turnovers should net to zero. But in the code we compute the 8.9% without miscellaneous plays, which turn over 40% of the time, and count passing plays slightly differently from the plays we charge it on. Across all on-ball plays, the rate is 11.9%. Today on-ball turnovers net about −0.7 points per team game.

**Recommendation:**

- For each off-ball play type, expect its own turnover rate. Count it the same way as a player's own: turnovers while trying to score, with each player's bad passes taken out using his own split.
- For on-ball plays, expect the league rate across all on-ball plays (11.9%), so they net to zero.
- For extra off-ball and transition plays due to the player, expect the on-ball rate, the same way we compare their points with on-ball plays.

**What else changes:**

- Each off-ball play type nets to zero across the league, so off-ball PC drops by about 0.9 points per team game, about 0.02 per spot-up for an average shooter.
- An extra off-ball play now also gets credit for the turnovers the on-ball play it replaced would have had.
- Do it together with C, so on-ball plays net to zero on points and turnovers at the same time.

### E. No on-ball row means no on-ball volume adjustment

In 2024-25, 36 of 431 qualified players had no on-ball play-type row: fewer than 10 plays in each of isolation, pick-and-roll, post-up and miscellaneous. We don't adjust their on-ball baseline for volume at all. Players with a few on-ball plays get the raised baseline for low volume. For example, Keegan Murray (3.3 on-ball plays per 75) loses 1.25 PC per 75 to the raised baseline, while Jeff Green (no row) loses nothing.

**Different rule.** For off-ball, we count a missing row as zero plays, with the raised baseline, unless the data has a visible hole. We should do the same for on-ball.

**Recommendation:** apply the off-ball missing-row rule (appendix). These low-usage role players would lose about 2 PC per 75, so do it together with item A's re-estimate of the on-ball curve, since we take from that curve how much to raise the baseline for low volume.

### F. Passer and shooter can both claim the same advantage

A spot-up after a pass:

- **The passer's** PC includes the gap between that shot and the on-ball baseline.
- **The shooter,** if he's above his expected spot-up volume, also has his baseline lowered: we treat the extra spot-ups due to him as replacing an average on-ball play.

We may be counting some advantages more than once. This is the double-counting check already planned for step 10: add up player PC by team and compare with the team's actual points above baseline.

### G. Passing is padded, scoring isn't

**Same principle.** We remove luck only where the result depends on someone other than the player. A passer doesn't control whether teammates make shots. A scorer's makes and misses are his own. **Keep.**

### H. Shot-quality padding only from 2025-26 on

From 2025-26 on, we pad passing toward each passer's own shot quality. For earlier seasons, we pad toward the league average.

**Same measure, different padding target.** Points per passing play means the same thing in every season. Only the value we pull it toward differs, and only where the data exists. Typical difference 0.07 PC/75. **Keep**, and recheck the amount of padding at the end of 2026-27, the first full season pair.

### I. Data limits

These are simplifications we make because of the data, not different principles:

- **Transition passing quality.** We assume it's the same multiple of the passer's half-court quality as the league ratio.
- **The half-court/transition split of passing plays.** We estimate it with a regression.

**Keep, and document.**

### J. Off-ball passing counts as on-ball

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

### K. Floor raising PC is shown as its own column

On the site, we show the on-ball baseline's volume part as its own column, Floor raising PC. So there Scoring PC + Passing PC + Floor raising PC = Total PC.

**Presentation only, but it should change.** By principle 2, the volume part is part of the on-ball baseline, like any other part of a baseline. Showing it separately makes it look like a third kind of contribution alongside scoring and passing.

**Recommendation:** fold it into the on-ball baseline on the site, spread across his on-ball scoring and passing plays, so Scoring PC + Passing PC = Total PC. Do it with or after item A's re-estimate of the on-ball curve, since that changes the numbers.

### L. On-ball volume is per game

How each part of the system handles totals and rates:

- **PC:** we add it up over the season's plays.
- **Off-ball expected plays:** we set them per possession and add them up to season totals.
- **Padding:** we add a fixed number of plays to his season totals.
- **rORTG and the per-game, per-36 and per-75 figures:** for reporting only; we compute nothing from them.
- **On-ball expected plays and the curve:** the code measures these per game.

**Different principle.** Per game mixes volume with minutes. A bench player looks like a low-volume player even if he creates at a starter's rate while he's on the floor:

| Possessions per game | On-ball plays per game | On-ball plays per 75 |
|---|---|---|
| Under 25 | 2.4 | 7.9 |
| 25–40 | 3.6 | 8.3 |
| 40–60 | 6.6 | 9.9 |
| 60+ | 14.3 | 15.6 |

**Recommendation:** measure on-ball volume per 75 possessions, with 11.3 per 75 expected (section 2.2), and re-estimate the curve in those units (item A).

### M. No team-environment share for on-ball volume

For off-ball, we split a player's extra or missing plays between him and his team environment, by comparing players who change teams with players who stay. For on-ball, we credit or charge him for all of it.

**Different principle.** A team's roster shapes on-ball volume too: on a team short of other creators, a random player would also absorb more than an equal share. **Recommendation:** estimate the share the same way as for off-ball, together with item A's re-estimate of the on-ball curve.

### Suggested order

1. **C and D together:** the on-ball baseline code change and matching turnover expectations. Clear changes for every player.
2. **A, L and M together, then E:** re-estimate the on-ball curve with luck removed, per 75 possessions, with a team-environment share; then apply the missing-row rule to on-ball.
3. **F,** in the step 10 double-counting check.
4. **K:** fold Floor raising PC into Scoring PC and Passing PC on the site, with or after A.
5. **J:** revisit if we find a data source.

---

## Appendix: missing play-type rows

NBA.com drops a player's row for a play type he ran fewer than 10 times.

- **Normally, we count a missing row as zero plays.** He still has expected plays for that play type, so we judge it as plays below expected.
- **The exception is when the data has a visible hole:** he was expected to run 20 or more of those plays, and his box score has at least that many possessions missing from the play-type data. Then we treat the row as unknown, with no expected plays.

Today we apply this rule to off-ball and transition only. Section 3, item E recommends applying it to on-ball too.
