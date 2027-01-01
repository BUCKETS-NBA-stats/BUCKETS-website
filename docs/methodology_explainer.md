# Our new stats explained

We have developed a proprietary set of stats to measure offensive creation. For an overview of what they are and how to use them, [see here](our-stats.html). For a more detailed explanation of the methodology, see below.

Numbers are from 2025-26 unless noted.

---

## Philosophy

Our goal is to measure how well NBA players create offensive advantages and help their teams cash them in.

We built these stats based on two key principles that we didn't see reflected in any other public stats:

- **Measure scoring and passing together.** Once a player has created an advantage, the best way to cash it in may be to shoot or to pass, depending on how the defense reacts. The best offensive players blend both. To account for this, we must measure scoring and passing in the same units, against the same baselines, and add them together.
- **Measure every advantage against what would have happened otherwise.** To measure the advantage a player created on a given play, we have to estimate what would have happened instead with a random player in their place. It's a lot easier for a player to be efficient on open shots his teammates and system created for him than it is to reach the same efficiency when creating in the half court against a set defense. The latter is much more valuable.

---

## How the stats are calculated

The overall approach: add up all the points a player generated and the plays it took to get there (considering scoring and passing together). Then, create a counterfactual baseline: what we would have expected to happen on those plays with a random player in that place instead.

### Points and plays

**Principles:**
- **Count all the points generated,** free throws included.
- **Count all the plays it took to get there:** makes, misses, free-throw trips, and turnovers.
- **Credit the player for what he can control.** A scorer controls his own makes and misses. A passer controls how good a shot he sets up, but not whether his teammate makes it.

**Method:**

**Scoring** is straightforward to measure.

- **Plays:** his shots, free-throw trips, and turnovers while trying to score. NBA.com reports these as possessions in its play-type data. We take out his bad-pass turnovers (the play-by-play records what kind of turnover each one was), because we count those as passing plays.
- **Points:** every point he scored, free throws included.
- **Turnover charge:** turnovers and misses both generate zero points, but unlike a miss a turnover doesn't create a chance at an offensive rebound. To account for this, for each turnover we subtract the expected value of an offensive rebound: the league's offensive rebound rate × putback points per play, about 0.33 points.

**Passing** follows a similar approach, although we have to make some estimates given gaps in the public data (see the [appendix](#appendix-how-we-handle-gaps-in-data-sources) for details).

- **Plays:**
  - **Passes followed by a shot or a shooting foul:** NBA.com's potential assists and free-throw assists.
  - **Bad passes:** from the play-by-play.
  - **Passes the receiver immediately turned over.** We add the league average chance of this, based on the play context. We use league average to avoid crediting or punishing the passer for how good his teammate is at protecting the ball.
- **Points:**
  - **Shots after his passes:** his assisted points, counting only shots within one dribble (to match the NBA's definition of potential assists).
  - **Free throws after his passes:** the league's average values, so his shooters' free-throw shooting doesn't count for or against him.
- **Turnover charge:** 0.33 per bad pass and per receiver turnover.

**What the player can control.** A passer controls how good a shot he sets up, not whether it goes in. To account for this, we pad his points per potential assist toward an estimate of the shot quality he created. The padding depends on the available data:
- **Starting in 2025-26,** we have access to the NBA's shot quality estimates. We pad with 600 potential assists at the average shot quality of the player's passes.
- **Before 2025-26:** without that shot quality data, we pad with 700-800 potential assists at the league average, depending on the season.
- This level of padding is reasonably predictive, but imperfect. If we had access to better passing quality data, that would improve our estimates.

We don't pad scoring: a scorer's makes and misses are his own.

**Splitting shot quality between passer and shooter (starting in 2025-26).** We fit a model that assesses how much the shooter vs the passer drives the quality of the shot, and distribute the credit accordingly. (Generally it's 90% the shooter, 10% the passer).

### Counterfactual baseline

For each player, we start the baseline at how many points per play (scoring and playmaking) a random player would generate in this context. By default we consider the whole league when drawing random players, but we can also look only at players on title-caliber teams. This is discussed further below.

In the playoffs, we also account for the opposing defense and the playoff offensive environment.

Then we adjust that baseline based on the player's volume. The key question is what kind of possessions he displaced by taking on more or less volume than a random player would have. That differs between two kinds of plays:

- **On ball:** creating against a set defense is hard, but someone has to do it. A player who has more of these plays takes that burden off of his less able teammates. A player who takes fewer leaves his teammates to absorb more of those difficult plays. We explain why in [The Westbrook Theorem](floor%20raising.html).
- **Space, Crash, Connect, and Transition:** a player who creates more of these chances leaves fewer plays where his team needs to create on-ball in the half court. A player who creates fewer forces his team to fill the gap with more on-ball attempts instead.

#### On ball

On-ball plays are isolations, pick-and-rolls as the ball handler, post-ups, plus a few miscellaneous plays as tagged by Synergy.

**Principles:**
- **Someone has to create against a set defense.** Teams can limit this a bit through system plays and running in transition, but every team nonetheless has about 50 on-ball plays per game that someone needs to absorb.
- **On-ball play types are fungible.** Isolations, pick-and-rolls, and post-ups are different ways of attacking a set defense. Different teams choose different mixes, but the total amount of on-ball play is quite consistent across teams. So we start every on-ball play, scoring or passing, at the league average for all on-ball plays.
- **Someone has to absorb that volume.** With five random players on the floor, we would assume each takes an equal share.
- **A player who takes more or less than his share changes who else gets the ball.** We assume teams are smart. When a player takes more, the team displaces its worst on-ball options first. When he takes less, the team fills in with its best remaining alternatives first. We judge his plays against the possessions of the typical player he would have displaced, or of the players who would have filled in for him.

**Method:**

We build the baseline in three steps:

1. We first value every play he had at the on-ball average.
2. We then compare his actual plays with the expected plays, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play above expectations, we use the value of the typical play it would have displaced instead of the on-ball average. For each play below expectations, we add the gap between the on-ball average and the play a typical teammate would have taken.

- **Expected plays.** We start from a baseline that each player on the court carries an equal one-fifth share of the league average on-ball load. That works out to 7.72 on-ball plays per 75 possessions.
- **Fraction due to the player.** When a player has more or less volume than that baseline, part of that is due to his skill and play, and part to the other options the team does (or doesn't) have. We estimate this fraction by comparing players who change teams with players who stay: 91% of the gap is due to the player.
- **Value of the displaced plays.** To avoid crediting or punishing a player for the quality of his teammates, we assume random teammates. To do that, we line up on-ball player-seasons from least to most efficient (accounting for variance in small samples). Then we assume a team displaces its least efficient options first. For a team of random players, their 5th on-ball play per 75 will be worth 0.79, the 10th 0.84, and the 20th 0.89; the 26th is about at the on-ball average (0.93).

As a result, the heaviest creators have the lowest baselines per play, and low-usage players have the highest.

[The Westbrook Theorem](floor%20raising.html) charts the values of the displaced plays and works through an example.

#### Space, Crash, Connect, and Transition

These are different ways of pressing an advantage that has already been created. We group them into:

- **Space:** half-court actions that attack the perimeter: spot-ups, off-screens, handoffs, and pops.
- **Crash:** half-court actions that attack the basket: cuts, putbacks, and rolls.
- **Connect:** half-court passes outside of on-ball plays, such as entering the ball into the post, facilitating from the elbow, or swinging the ball around the perimeter.
- **Transition:** all scoring and passing in transition.

**Principles:**
- **These plays are better than the alternative.** A possession that doesn't become one of these chances becomes a half-court on-ball attempt. After the turnover charge, their averages range from 0.97 (handoffs) to 1.31 (cuts), against 0.93 for an on-ball play.
- **A player gets some of them naturally from his role.** A shooting guard gets spot-up chances and a center gets putback chances just based on where they are positioned on the court. A random player in the same role, on the same team, would have gotten those too.
- **A player can create more of them, or fewer.** By moving without the ball, crashing the glass, and running the floor, a player turns half-court attempts into these better chances.
- **So we judge his extra plays against the on-ball plays they would have displaced,** and his missing plays against the better chances a random player would have created.

**Method:**

We build the baseline in three steps:

1. We first value every play he had at the play-type average.
2. We then compare his actual plays with the expected plays for his role, and work out how many of his extra or missing plays are due to him.
3. Finally, we value those plays. For each extra play above expectations, we use the on-ball average instead of the play-type average, since an on-ball play is what it would have displaced. For each play below expectations, we add the gap between the play-type average and the on-ball average.

- **Expected plays.** We estimate them from the player's position (Basketball-Reference's lineup-based estimate, from 1 for a pure point guard to 5 for a pure center) and possessions.
- **Fraction due to the player.** Some extra plays come from the team environment, not the player. We estimate the fraction by comparing players who change teams with players who stay.

| Play type | Fraction of extra plays due to the player | Play-type average |
|---|---|---|
| Cut | 0.75 | 1.31 |
| Transition | 0.80 | 1.19 |
| Putbacks | 0.90 | 1.11 |
| Roll and pop | 0.53 | 1.11 |
| Spot-up | 0.79 | 1.06 |
| Connect passes | 0.75 | 1.01 |
| Off-screen | 0.65 | 1.00 |
| Handoff | 0.57 | 0.97 |

Play-type averages are net points per play, after the turnover charge. The on-ball average is 0.93.

**Rolls and pops.** Synergy tracks rolls and pops together. The screener in these plays chooses whether to roll or pop to attack the defense, so we judge them against a shared baseline. We then split rolls into Crash and pops into Space based on the shot type and distance.

#### Turnovers in the baseline

A random player commits turnovers too, so every baseline includes the turnover charge at the league rate for that kind of play: for example, 3.4% on spot-ups, 10% in transition, 13% on Connect passes, and 14% on ball.

#### Title-caliber baseline

Our default baseline is drawn from players across the whole league. To evaluate how a player would perform with the best teammates, we can instead construct a baseline of players drawn from title-caliber teams. For details on how we construct that baseline, see [Raising the Ceiling](raising%20the%20ceiling.html).

This baseline is higher, so results in lower rPC across the board. However, some players retain more value than others. We use "ceiling factor" to measure this. A player who loses the expected amount of value has a score of 100. A player with a score of 110 retains one standard deviation more value than expected. A player with a score of 90 loses one standard deviation more value than expected.

#### Playoffs

In the playoffs, we make a couple of adjustments to the approach, to account for the smaller sample size and different environment.

- **What a random player would generate.** We start from the regular-season average for each kind of play and adjust it in two steps. The first is for how much harder it is to score in the playoffs in general. The second is for how good the defenses he faced were, judged by their regular-season points allowed per 100 possessions and weighted by his minutes against each.
- **Expected volume.** A few playoff games are too few to show how many cuts, spot-ups, or putbacks we should expect based on position. So we use the regular-season pattern, scaled to how often each kind of play happens in the playoffs.
- **Passing.** Before 2025-26, we pad the player's points per potential assist toward his regular-season level instead of the league average, adjusted for his opponents and for the playoffs as a whole. Starting in 2025-26, we pad toward the average shot quality of his playoff passes, which already reflects the defenses he faced.

---

## Limitations

We believe that the stats introduced here are the best numbers to look at first to understand how a player performs on offense. However, they are not perfect.

To state the obvious, these are offense-only stats. They don't account at all for rebounding or defense, and rPC is not intended as an "all in one" like RAPM or its many relatives.

In the regular season, we don't adjust for the quality of the opposing defense a player faces (in the playoffs we do). Apart from estimating how much of a player's volume is due to his team rather than to him, we also don't adjust for a team's own roster, rotations, and scheme.

We only see possessions that end with a scoring attempt, a playmaking attempt, or a turnover. For example, we don't measure the ways that players indirectly warp the defense through gravity and hockey assists. That said, we believe that these indirect impacts are correlated with the direct impact that we do measure. The players who have the highest Space and Crash rPC will have the most gravity, and the best on-ball creators will also generate the most hockey assists.

However, there are other elements of offense that we don't measure, even indirectly. For example, we can't see "record scratches" that fizzle out an action and allow the defense to reset. We also don't measure how players impact offense beyond scoring and playmaking, through things like setting screens, boxing out, or calling out plays.

There are also some boring but important data limitations. Our data sources have gaps and don't directly tie together, so we fill in and connect them with estimates (see the [appendix](#appendix-how-we-handle-gaps-in-data-sources)). Shot quality data only starts in 2025-26, and in some seasons we have to estimate which plays a player's passes came from. The further back we go, the more we have to estimate. All of these make the stats here imperfect measures of what they are trying to measure.

Finally, like with any stats, these stats are a complement to watching games, not a substitute. Our stats are useful as a way to identify interesting patterns to dig into with film (e.g., "Dwight Howard seemed to be an efficient roll man, yet he wasn't used that way very much — why was that?"). They are also a helpful way to quantify something that you noticed while watching (e.g., "Dwight's post-ups looked really awkward and disjointed; how effective were they?"). If all you do is look at these stats in isolation, you will miss the deeper insights.

---

## Appendix: how we handle gaps in data sources

We draw on several public sources that all quantify some aspect of a player's creation:

- **Box score:** points, shots, free throws, assists, and turnovers.
- **Synergy:** play types, from NBA.com and, back to 2005-06, an archive of Synergy's own files.
- **Tracking data:** passing, and each player's jumpers split into catch-and-shoot and pull-up (from 2013-14).
- **Play-by-play:** where each shot was taken, how it was described ("tip layup", "running dunk"), who assisted on it, which turnovers were bad passes, and who was on the floor for each possession.
- **Shot quality data:** the expected FG% on each shot (from 2025-26).
- **Team net ratings:** each team's regular season points scored minus points allowed per 100 possessions, used for the title-caliber baseline.

There are two challenges we have to deal with:

- **The play-type data can be messy.** Not every game is included, players who ran a play type fewer than 10 times are left out, and sometimes high-volume players go missing (for example, a traded player's plays with his second team). It also doesn't include every point, assist, and turnover we see in the box score.
- **The sources are not linked together.** For example, we know how often a player isolates and how often he shoots pull-up 3s, but not how many pull-up 3s he shoots out of isolations.

We fill in missing play types from what we know about the player and his team. From his box score and his team's totals in each play type, we know how many of his plays are missing; from his own history, we know which play types they likely came from. Where Synergy's archive has the missing plays, we use those instead. Where the play-type data skips games, we scale it up to all the games played. For most players the estimate is only a handful of plays, but where we had to fill in bigger gaps (more than 10 plays, and over 10% of his play-type plays), we mark the player with †.

We connect the different sources by triangulating with what we know about basketball. For example, the play-type data doesn't include where a player shot from in each play type. But if a player runs a lot of cuts and takes a lot of shots within 3 feet, it's a safe bet that most of those close shots came on cuts and not isolations.

To do this for every player, we start from the typical mix of shot distances in each play type (cuts mostly at the rim, isolations spread across the floor). Then we adjust it until it matches everything we know about that player at once: his shots in each play type, his shots from each distance, and his catch-and-shoot and pull-up jumpers. Shot descriptions give us minimums: a player has at least as many putbacks (according to Synergy) as he has shots listed as "tip ins" at the rim in the play-by-play.

We tested this against 13 seasons of data, and our estimate is that this approach maps about 94% of shots to the right distance. This isn't perfect, but we think it is close enough to be useful for analysis.

**Passing.** The public data leaves three gaps in a player's passing:

- **Which plays his passes came from.** NBA.com doesn't split his passes between On ball, Connect, and Transition. Synergy reported this data publicly from 2009-10 to 2023-24, and we use those numbers where we can. For other seasons, we estimate some or all of the split from things like his play types, box score, and tracking data.
- **Which plays his bad passes came from.** The play-by-play tells us how many bad passes he threw, but not which play types they came from. NBA.com's data gives us the ones in transition. We estimate the split of the rest from his turnovers in each play type.
- **Which assists came within one dribble.** NBA.com's potential assists only count shots within one dribble, but its assisted points count every assist. We estimate how many points to leave out from how the play-by-play describes his teammates' shots (a "pullup" or "step back" came after a dribble) and where they took them.

**Earlier seasons.** The further back we go, the more we have to estimate. Before 2013-14 there's no camera tracking, so we estimate a player's passing from his assists, the play-by-play, and Synergy's counts of his passes, and we show shot zones only in total. We also account for changes in scorekeeping. For example, in those years Synergy's scorekeepers filed many turnovers on plays where a player caught the ball (spot-ups, cuts, and the like) as miscellaneous plays, so we move them back onto each player's catch plays. In testing, these methods are able to replicate the full data quite closely.
