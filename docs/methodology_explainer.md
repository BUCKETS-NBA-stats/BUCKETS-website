# How BUCKETS works

Numbers are from 2025-26 unless noted.

---

## Overview

BUCKETS measures how well NBA players create offensive advantages and help their teams cash them in.

We built it based on two key principles that we didn't see reflected in any other public stats:

- **Measure scoring and passing together.** Once a player has created an advantage, the best way to cash it in may be to shoot or to pass, depending on how the defense reacts. The best offensive players blend both. To account for this, we must measure scoring and passing in the same units, against the same baselines, and add them together.
- **Measure every advantage against what would have happened otherwise.** The natural flow of a game produces some good shot chances and some poor ones, so scoring 1.0 points per play is very good in some situations and poor in others. To measure the advantage a player created on a given play, we have to estimate what would have happened instead with a random player in their place.

**How the numbers are built.** For every play a player finishes or sets up, we build a baseline: our best estimate of how efficiently the team would have used that possession otherwise, given the type of play and the player's role. That gives four core stats:

- **Plays: volume.** The possessions he used trying to score or set up a teammate: his shots, free-throw trips and turnovers, plus his passes that led right to a shot or free throws, and his bad-pass turnovers. **Creation usage** is his plays per 100 possessions while he's on the court.
- **PC (points created): production.** The points from those plays: every point he scored, free throws included, plus the points his teammates scored right after his passes.
- **rPC (relative points created): value added.** His points created minus the baseline, accounting for turnovers and teammate shooting luck.
- **rORTG (relative offensive rating): efficiency.** rPC per 100 plays. You can think of it like a relative true shooting that accounts for playmaking, turnovers, and situation. We leave it blank when a player has fewer than 10 plays in a context, where it is mostly noise.

Overall, these stats reward players who **score efficiently** themselves, **make plays** for their teammates, **avoid turnovers**, and **minimize tough shots** for the rest of the team. The one we look at most is rPC. In a typical season, the best two or three players will be above +5 rPC per game, about 10 will be above +3, and about 25 will be above +2.

We can break these stats down in different ways:

- **by game**, per minute (usually per 36), or per possession (usually per 75)
- **by context**: on ball, off ball, and transition. We can further subdivide off ball into situations like crashing or spacing.
- **by component**: scoring vs playmaking.

---

## What these stats are useful for

### Understand players' roles and effectiveness

The stats we usually look at can make two very different players look alike. In 2017-18, Anthony Davis averaged 28.1 points and 2.3 assists for New Orleans on 61% true shooting. In 2018-19, Kawhi Leonard averaged 26.6 points and 3.3 assists for Toronto on 61% true shooting.

Watch them play, though, and you see two different jobs. Leonard created most of his offense himself, with the ball in his hands against a set defense. Davis got much of his without the ball: rolling to the rim after a screen, cutting and cleaning up misses.

Our stats show that difference. Both added a lot of value, but in different places:

| | Davis, 2017-18 | Leonard, 2018-19 |
|---|---|---|
| Creation usage | 38.0% | 43.2% |
| PC per 75 | 32.4 | 35.6 |
| **rPC per 75** | **+3.00** | **+3.65** |
| On-ball rPC per 75 | +0.61 | +2.04 |
| Off-ball rPC per 75 | +1.64 | +0.55 |
| Transition rPC per 75 | +0.75 | +1.07 |
| rORTG | +10.5 | +11.3 |

In our stats you can see that, despite scoring less, Leonard contributed a bit more offense than Davis when you include playmaking. We can also see the difference in where they drove their value between on ball and off ball.

You can explore more players on our [Player Career](player.html) page.

### Analyze how team offenses fit together

Looking across a team's players shows who fills which roles and how well the pieces fit. Take the [2016-17 Houston Rockets](team.html?team=HOU&season=2016-17):

- The offense ran through James Harden. He used 39.8 on-ball plays per 75 possessions, nearly two-thirds of a team's on-ball load, and added +4.34 per 75 on them, second in the league behind Chris Paul.
- Lou Williams gave them a second on-ball scorer: +2.74 per 75 on the ball, at +13.3 rORTG.
- Around them were players who added value off the ball. Ryan Anderson spaced the floor (+1.01 per 75 in Off-ball: Space, at +17.1 rORTG). Eric Gordon and Patrick Beverley added a little as spacers (+0.38 and +0.40) and as secondary creators (+0.30 and +0.73 on-ball).
- Clint Capela and Montrezl Harrell finished at the rim on cuts and putbacks (Off-ball: Crash, +1.24 and +1.38 per 75), and Nene as a roller (Off-ball: Partner, +1.22).

You can explore more on our [Team overview](team.html) page.

### See where players stand in the league

In 2025-26, Nikola Jokic added the most value overall (+7.46 rPC per game), and Shai Gilgeous-Alexander the most on the ball (+5.49 per game). See the [League summary](league.html).

### Compare players across seasons

These stats aren't the final word on offense. But the players with the highest regular-season peaks since 2013-14 (the average of their five best seasons of rPC per game) are a who's who of the best offensive players of the era: Stephen Curry, Nikola Jokic, Chris Paul, LeBron James, Kevin Durant, James Harden and Damian Lillard. See [All-time peaks](all%20time%20peaks.html).

### Do deeper research

Our [All-time leaders](leaders.html) page ranks every regular season and playoff run since 2013-14 by any of our stats, per game, per 36 minutes or per 75 possessions. That can turn up patterns worth digging into on film.

---

## How the stats are calculated

### Measure scoring and passing together

**Principles:**
- **Consider scoring and passing together.** Both are ways to cash in an advantage, so we measure them in the same units, in the same categories, against the same baselines, and add them up.
- **Count all the points generated,** free throws included.
- **Count all the plays it took to get there:** makes, misses, free-throw trips and turnovers.
- **Credit the player for what he can control.** A scorer controls his own makes and misses. A passer controls how good a shot he sets up, but not whether his teammate makes it.

**Method:**

**Scoring** is straightforward to measure.

- **Plays:** his shots, free-throw trips and turnovers while trying to score. NBA.com reports these as possessions in its play-type data. We take out his bad-pass turnovers (using PBPStats' split of his turnovers), because we count those as passing plays.
- **Points:** every point he scored, free throws included, from the same data. Technical free throws aren't part of any play, so we show them in his on-ball points but leave them out of points created.
- **Turnover charge:** turnovers and misses both generate zero points, but unlike a miss a turnover doesn't create a chance at an offensive rebound. To account for this, for each turnover we subtract the expected value of an offensive rebound: the league's offensive rebound rate × putback points per play, about 0.33 points.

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
| Points on shots after his passes | Points created by his assists, scaled down. Potential assists are defined as shots within one dribble, whereas scorekeepers can credit assists after multiple dribbles. To keep our definitions consistent, we count only the part of his assisted points that came on shots within one dribble. We start from the league-wide share that season (from NBA.com's tracking shot data). The play-by-play describes each shot (pull-up, step-back, driving and so on), so we can see whether his passes lead to shots after a dribble more or less often than the league's do, and we move his share up or down by that much. Each arena's scorekeepers use those words more or less often, so we compare his shots with what the arenas he played in record for other teams. For passers with few assists, we lean toward the league share, adding 200 assisted points at the league share. Big men tend to have the lowest shares: their passes often go to guards who then drive or pull up. Before 2015-16, too few shots were described to tell passers apart, so every passer gets the league share. We then adjust this for teammates' shooting luck (below). |
| Points on free throws after his passes | 1.7 per free-throw assist. A free-throw assist is a pass to a teammate who was fouled and made at least one free throw. To avoid crediting or penalizing a passer for his teammate's free-throw shooting, we use the league-wide average value of these trips. |

- **Turnover charge:** the same 0.33 points per bad-pass turnover as for scoring.
- **Half court vs transition.** NBA.com doesn't split passing by situation. We estimate the split between the two with a regression.

**What the player can control.** A passer controls how good a shot he sets up, not whether it goes in. To account for this, we pad his points per potential assist toward an estimate of the shot quality he created. The padding depends on the available data:
- **From 2025-26 on:** 600 potential assists at his own shot-quality estimate: the expected value of the shots after his passes, from NBA.com's expected-make probability (xFG) on each shot.
- **Before 2025-26:** without that shot data, 400 potential assists at the league average.
- This level of padding is reasonably predictive, but imperfect. If we had access to better passing quality data, that would improve our estimates.

We don't pad scoring: a scorer's makes and misses are his own.

**Splitting shot quality between passer and shooter (from 2025-26 on).** We fit a model that assesses how much the shooter vs the passer drives the quality of the shot, and distribute the credit accordingly. (Generally it's 90% the shooter, 10% the passer).

**Example: Cade Cunningham:**
- **Scoring.** He scored 1,509 points on 1,434 scoring plays: 1,189 shots, 156 free-throw trips without a shot, and 89 turnovers while trying to score. That's 1.05 per play. His 22 technical free throws came from no play, so they're left out.
- **Passing.** Teammates took 1,052 shots within one dribble of his passes and scored 1,356 points on them: his 1,584 assist points × 0.856, his share of assist points on shots within one dribble (the league's share is 0.817). He had 73 free-throw assists, worth 1.7 × 73 = 124 points; 14.6 of them (0.2 × 73) came without a shot, so they add 14.6 plays. He committed 147 bad-pass turnovers. That's a total of 1,480 points on 1,214 passing plays (1,052 + 14.6 + 147), or 1.22 per play.
- **Together:** 2,989 points on 2,647 plays (1,434 + 1,214).
- **Teammates' shooting luck.** He had 1,067 potential assists (including free-throw assists without a shot), resulting in his teammates scoring 1,480 points, or 1.388 per play. We add in 600 potential assists at his own shot-quality estimate (1.267). That gives an estimate of Cunningham's true points per potential assist of 1.345.

### Measure every advantage against what would have happened otherwise

For each player, we start the baseline at what a random player scores on this kind of play (in the playoffs, this needs to account for the opposing defense and the playoff offensive environment). Then we ask which other possessions he displaced by taking on more or less volume than a random player would have. That differs between two kinds of plays:

- **Off-ball and transition:** a player who creates more of these displaces half-court on-ball attempts. A player who creates fewer forces his team to fill the gap with more half-court on-ball attempts instead.
- **On-ball:** the total is fixed. A player who takes more displaces his teammates' weakest on-ball plays. A player who takes fewer leaves plays for his teammates to absorb.

#### Off-ball and transition

Off-ball plays are spot-up, off-screen, handoff, roll and pop, cut and putbacks. Transition includes transition scoring and transition passing.

**Principles:**
- **These plays are better than the alternative.** A possession that doesn't become an off-ball or transition chance becomes a half-court on-ball attempt. After the turnover charge, off-ball and transition averages range from 0.99 (handoffs) to 1.34 (cuts), against 0.97 for an on-ball play.
- **He gets some of them from his role anyway.** A shooting guard gets spot-ups and a center gets putbacks and rolls. A random player in the same role, on the same team, would have gotten those too.
- **A player can create more of them, or fewer.** By moving without the ball, crashing the glass and running the floor, a player turns half-court attempts into these better chances.
- **So judge his extra plays against the on-ball plays he replaced with them,** and his missing plays against the better chances a random player would have created instead.

**Method:**

We build the baseline in three steps:

1. We first value every play he had at the play-type average.
2. We then compare his plays with the expected plays for his role, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play above expectations, we use the on-ball average instead of the play-type average, since an on-ball play is what the play displaced. For each play below expectations, we add the gap between the play-type average and the on-ball average.

- **Expected plays.** We estimate them from the player's position (Basketball-Reference's lineup-based estimate, from 1 for a pure point guard to 5 for a pure center) and possessions. For transition, we count scoring and passing plays.
- **Fraction due to the player.** Some extra plays come from the team environment, not the player. We estimate the fraction by comparing players who change teams with players who stay.

| Play type | Fraction of extra plays due to the player | Play-type average |
|---|---|---|
| Cut | 0.75 | 1.34 |
| Transition | 0.80 | 1.19 |
| Putbacks | 0.90 | 1.15 |
| Roll and pop | 0.53 | 1.14 |
| Spot-up | 0.79 | 1.07 |
| Off-screen | 0.65 | 1.01 |
| Handoff | 0.57 | 0.99 |

Play-type averages are net points per play, after the turnover charge. The on-ball average is 0.97.

- **Passing.** We include passing in transition but not in off-ball, because we can't separate off-ball passes from on-ball passes in NBA.com's data.

**Example: OG Anunoby (forward, 3.9 on the position scale), 397 spot-ups against 294 expected:**

| | Plays | Net points per play | Baseline points |
|---|---|---|---|
| Expected for his role | 293.9 | 1.071 | 314.7 |
| Extra, due to the team environment | 21.7 | 1.071 | 23.2 |
| Extra, due to him: replaced on-ball plays | 81.5 | 0.975 | 79.4 |
| Shot quality his passers set up | — | — | −0.1 |
| **Total** | **397.0** | **1.051** | **417.2** |

His PC on spot-ups is 465.4 points. After the turnover charge on his 15 turnovers (15 × 0.33 = 5.0), that's 460.4 net points, so his rPC is 460.4 − 417.2 = +43.2.

**Example: Mitchell Robinson (center, 4.8 on the position scale), 14 transition plays against 83 expected:**

| | Plays | Net points per play | Baseline points |
|---|---|---|---|
| His transition plays | 13.8 | 1.188 | 16.4 |
| Missing, due to the team environment: a random player on his team wouldn't have had these either | 13.9 | — | — |
| Missing, due to him: on-ball plays the team ran instead | 55.5 | 0.213 expected value lost on each (1.188 − 0.975) | 11.8 |
| **Total** | **83.2 expected** | **2.04 per play he had** | **28.3** |

We judge his 13.8 transition plays against 28.3 points: the transition average on the plays he had, plus what the team lost on the chances he didn't create. His PC in transition is 24.5 points, with no turnovers, so his rPC is 24.5 − 28.3 = −3.8.

#### On-ball

On-ball plays are isolation, pick-and-roll ball handler, post-up, miscellaneous and half-court passing.

**Principles:**
- **Someone has to create against a set defense.** Not every possession can be off-ball or transition. Teams keep these to a minimum, but what's left, about 75 on-ball plays a game, someone has to absorb.
- **On-ball play types are fungible.** Isolations, pick-and-rolls, post-ups and passes are different ways of attacking a set defense. Different teams choose different mixes, but the total amount of on-ball play is quite consistent across teams. So we start every on-ball play, scoring or passing, at the league average for all on-ball plays.
- **Someone has to absorb that volume.** With five random players on the floor, we would assume each takes an equal share.
- **A player who takes more or less than his share changes who else gets the ball.** We assume teams are smart. When a player takes more, the team displaces its worst on-ball options first. When he takes less, the team fills in with its best remaining alternatives first. We judge his plays against the possessions of the players he displaced, or of the players who filled in for him.

**Method:**

We build the baseline in three steps:

1. We first value every play he had at the on-ball average.
2. We then compare his plays with the expected plays, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play above expectations, we use the value of the play it displaced instead of the on-ball average. For each play below expectations, we add the gap between the on-ball average and the play a teammate took in his place.

- **Expected plays.** We start from a baseline that each player on the court carries an equal one-fifth share of the league average on-ball load. That works out to 11.34 on-ball plays per 75 possessions.
- **Fraction due to the player.** When a player has more or less volume than that baseline, part of that is due to his skill and play, and part to the other options the team does (or doesn't) have. As with off-ball, we estimate this fraction by comparing players who change teams with players who stay: 93% of the gap is due to the player.
- **Value of the displaced plays.** We line up on-ball player-seasons from least to most efficient (accounting for variance in small samples) and assume a team displaces its least efficient options first. Of a team's 57 on-ball plays per 75 (5 × 11.34), the 5th is worth 0.88, the 11th 0.91 and the 30th 0.96; the 38th is about at the on-ball average. (We add the same small amount per possession to every player, 0.07 per 75, so the volume part nets to zero across the league.)

The volume part is part of the on-ball baseline. We spread it across his on-ball scoring and passing plays, so Scoring rPC + Playmaking rPC = Total rPC.

**Example: Luka Dončić, 31.2 on-ball plays per 75:**

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| Expected: equal share | 11.34 | 0.975 | 11.05 |
| Extra, due to the team environment | 1.39 | 0.975 | 1.36 |
| Extra, due to him: plays taken from the weakest options | 18.48 | 0.944 (rising from 0.920 to 0.961) | 17.44 |
| Adjustment to match league average to 0 | — | — | −0.07 |
| **Total** | **31.21** | **0.954** | **29.78** |

His PC on on-ball plays is 35.61 per 75. After the turnover charge, and with his passing padded, that's 34.31 net points, so his rPC is 34.31 − 29.78 = +4.53 per 75.

**Example: Derrick Jones Jr., 3.6 on-ball plays per 75:**

| | Plays per 75 | Net points per play | Baseline points per 75 |
|---|---|---|---|
| His on-ball plays | 3.62 | 0.975 | 3.52 |
| Missing, due to the team environment: a random player on his team wouldn't have had these either | 0.54 | — | — |
| Missing, due to him: plays his teammates took in his place | 7.18 | 0.081 expected value lost on each (0.975 − 0.894) | 0.58 |
| Adjustment to match league average to 0 | — | — | −0.07 |
| **Total** | **11.34 expected** | **1.113 per play he had** | **4.03** |

His PC on on-ball plays is 3.56 per 75. After the turnover charge, and with his passing padded, that's 3.09 net points, so his rPC is 3.09 − 4.03 = −0.94 per 75.

So the heaviest creators have the lowest baselines per play and low-usage players the highest.

#### Turnovers in the baseline

A random player commits turnovers too, so every baseline includes the turnover charge at the rate he would have committed them:

- **Off-ball and transition plays:** the league average for the play type, for example 2.6% for spot-ups and 8.8% for transition.
- **On-ball plays:** the league average for all on-ball plays (12.1%).
- **Extra off-ball and transition plays due to the player:** the on-ball rate, since we compare those with on-ball plays.

#### Playoffs

In the playoffs, we make a couple of adjustments to the approach, to account for the smaller sample size and different environment.

- **What a random player would score.** We start from the regular-season average for each kind of play and adjust it in two steps. The first is for how much harder it is to score in the playoffs in general. The second is for how good the defenses he faced were, judged by their regular-season points allowed per 100 possessions and weighted by his minutes against each.
- **Expected volume.** A few playoff games are too few to show how many cuts, spot-ups or putbacks we should expect based on position. So we use the regular-season pattern, scaled to how often each kind of play happens in the playoffs.
- **Passing.** Before 2025-26, we pad the player's points per potential assist toward his regular-season level, adjusted for his opponents and for the playoffs as a whole (rather than toward the league average). From 2025-26, we pad toward his playoff shot-quality estimate, which already reflects the defenses he faced.

---

## Limitations

We believe that the stats introduced here are the best numbers to look at first to understand how a player performs on offense. However, they are not perfect.

To belabor the obvious, these are offense-only stats. They don't account at all for rebounding or defense, and rPC is not intended as an "all in one" like RAPM or its many relatives.

In the regular season, we don't adjust for the quality of the opposing defense a player faces (in the playoffs we do). Apart from estimating how much of a player's volume is due to his team rather than to him, we also don't adjust for a team's own roster, rotations, and scheme.

We only see possessions that end with a scoring attempt, a playmaking attempt, or a turnover. For example, we don't measure the ways that players indirectly warp the defense through gravity and hockey assists. That said, we believe that these indirect impacts are correlated with the direct impact that we do measure. The players who have the highest off-ball rPC will have the most gravity, and the best on-ball creators will also generate the most hockey assists.

However, there are other elements of offense that we don't measure, even indirectly. For example, we can't see "record scratches" that fizzle out an action and allow the defense to reset. We also don't measure how players impact offense beyond scoring and playmaking, through things like setting screens, boxing out, or calling out plays.

There are also some boring but important data limitations. Our data sources have gaps and don't directly tie together, so we fill in and connect them with estimates (see the [appendix](#appendix-how-we-handle-gaps-in-data-sources)). Shot-quality data (xFG) only starts in 2025-26, and we don't have data to separate on-ball and off-ball passing in the half court. All of these make the stats here imperfect measures of what they are trying to measure.

Finally, like with any stats, BUCKETS is a complement to watching games, not a substitute. Our stats are useful as a way to identify interesting patterns to dig into with film (e.g., "Dwight Howard seemed to be an efficient roll man, yet he wasn't used that way very much — why was that?"). They are also a helpful way to quantify something that you noticed while watching (e.g., "Dwight's post-ups looked really awkward and disjointed; how effective were they?"). If all you do is look at these stats in isolation, you will miss the deeper insights.

---

## Appendix: how we handle gaps in data sources

We draw on several public sources that all quantify some aspect of a player's creation:

- **Box score:** points, shots, free throws, assists and turnovers.
- **PBPStats:** turnovers split into bad passes and the rest, and possessions played.
- **Synergy:** play types.
- **Tracking data:** passing, and each player's jumpers split into catch-and-shoot and pull-up.
- **Play-by-play:** where each shot was taken, how it was described ("tip layup", "running dunk"), and who assisted on it.
- **Shot quality data:** the expected FG% on each shot (from 2025-26).

There are two challenges we have to deal with:

- **The play-type data can be messy.** Not every game is included, players who ran a play type fewer than 10 times are left out, and sometimes high-volume players go missing (for example, a traded player's plays with his second team). It also doesn't include every point, assist and turnover we see in the box score.
- **The sources are not linked together.** For example, we know how often a player isolates and how often he shoots pull-up 3s, but not how many pull-up 3s he shoots out of isolations.

We fill in missing play types from what we know about the player and his team. From his box score and his team's totals in each play type, we know how many of his plays are missing; from his own history, we know which play types they likely came from. Where the play-type data skips games, we scale it up to all the games played. From 2013-14 to 2022-23 we don't need to estimate: an archive of Synergy's play-type data has every player's plays, including the ones NBA.com leaves out, so we use those. For 2023-24 the archive runs to March 20, so we use it as far as it goes and estimate only the rest of the season. For most players the estimate is only a handful of plays, but where we had to fill in bigger gaps (more than 10 plays, and over 10% of his play-type plays), we mark the player with †.

We connect the different sources by triangulating with what we know about basketball. For example, the play-type data doesn't include where a player shot from in each play type. But if a player runs a lot of cuts and takes a lot of shots within 3 feet, it's a safe bet that most of those close shots came on cuts and not isolations.

To do this for every player, we start from the typical mix of shot distances in each play type (cuts mostly at the rim, isolations spread across the floor). Then we adjust it until it matches everything we know about that player at once: his shots in each play type, his shots from each distance, and his catch-and-shoot and pull-up jumpers. Shot descriptions give us minimums: a player has at least as many putbacks at the rim as he has tip-ins. We use the same idea to estimate how many of a player's assists led to a shot after a dribble.

We tested this against 13 seasons of data, and our estimate is that this approach maps about 94% of shots to the right distance. This isn't perfect, but we think it is close enough to be useful for analysis.
