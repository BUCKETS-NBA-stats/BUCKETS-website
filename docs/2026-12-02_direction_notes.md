# BUCKETS direction notes — 2026-12-02 (updated 2026-12-03)

Status: baseline direction decided 2026-12-03 (see section 5). Playmaking and Hoops Junkie still open. This doc has five parts:

1. The original dictation and the follow-up, verbatim
2. A short summary of the ideas
3. Reactions so far, based on the four docs in this project (calculation_spec.md, padding_volume_methodology.md, pct_ast_pts_in_pa_spec.md, Project reference) and a look at hoopsjunkie.io
4. Questions to test in other chats that have more context
5. Decisions from the 2026-12-03 discussion (these override section 3 where they conflict)

Implementation plan: `2026-12-03_baseline_refinement_plan.md`.

---

## 1. Original dictation (verbatim; paragraph breaks added)

I'm going to dictate some general thoughts. We'll figure out how to incorporate later. First, on articulating what we're trying to do with this project. The goal of this set of stats is to quantify how well NBA players create offensive advantages and help their teams capitalize on them. And there's two fundamental insights that drive the approach. One is that the natural ebb and flow of an NBA game produces some shot opportunities that are good and some shot opportunities that are less good. When evaluating whether a player is creating and capitalizing on an advantage, we have to consider the counterfactual. How good a shot would a typical team in that specific situation have gotten? And how does that compare to what the player helped their team actually did? Achieving an average of 1.0 points per possession in some situations is quite good relative to what most teams can achieve. And in some other situations is quite bad relative to what most teams can achieve. You're not adjusting or accounting for that context. You miss a lot of important stuff. The second big insight is that when a player has created an advantage, the best way to capitalize on that might be to attempt to score themselves, or it might be to play make for a teammate, depending on how the defense responds. The best offensive players blend those two things together. Therefore, when we're analyzing this skill, we have to consider scoring and playmaking together. That's what Bucket's set of stats does.

Okay, next topic, and just transcribe here, or transcribe everything I'm saying. Don't try to do too much, reformat it or anything. Next topic is how do we measure all of the above? We've already got a lot of the approach worked out, which is in some of the other documents that we have. I think two refinements that we can make. One is on the playmaking side. What we want to do when evaluating a specific player is evaluate their playmaking based on the expected shot quality or possession quality net of turnovers and free throws that their passes are creating. If they pass to a teammate, what's the points per shot that they're generating on that? And even more ideally, we can break that down by specific situations, on ball versus off ball, transition, etc. When we were last working on this project, we were working on a way to estimate that. I'm not in love with the results that we got from that approach. I want to explore other options. There is some kind of shot quality metric that the NBA is now exposing through one of its endpoints that can say, here's the expected likelihood of a given shot going in. I'm wondering if there's a way that we can do that where we can trace that back to the pass that set up the shot. Does it meet our criteria of potential assists, and use that to construct a passing quality metric. With the idea being that if your passes lead to teammates having higher quality shots, then that probably means you're a better passer.

The other improvement I'd like to make is how we think about the baselines for different play types. Right now we've got basically 3 different approaches. The least sophisticated approach we have is for off-ball plays, where we compare everything to league average for that play type. Floored, I think, at half court, first shot half court offensive rating. For transition, we have this hybrid approach where if you're below a certain volume, if you're below the league average volume, we compare those shots to the average transition points per possession, or those plays rather, to the average transition points per possession. But if you're above average volume, we're assuming basically that you're helping your team get out in transition more, and you're actually converting half-court possessions into transition possessions. And we compare those possessions to a half-court points per possession. And then for on-ball plays, we have a more sophisticated version where we basically have done research that says the average team has 90 on-ball possessions, and here's the distribution of on-ball efficiency across the league, and therefore, the first on-ball possession you absorb is probably replacing another pretty good on-ball possession your team could have had, but the last one, I'm getting that backwards. The first one that you use is probably replacing the worst option on your team for on-ball possessions, and therefore that's quite valuable. But the 50th on-ball possession you use, you're probably crowding out a pretty good on-ball player. And based on that, we have a sliding scale benchmark of efficiency for on-ball plays. I said that was increasing order of sophistication because I think that last approach is the best encapsulation of the philosophy that we're trying to achieve.

And I'd like to explore whether we can get the transition and especially the off-ball plays into a similar sliding scale, what's the real counterfactual type of approach. So the idea would be, for example, on spot up and movement shooting and spacing plays, the first 1 or 2 of those shots that you get, okay, that's probably naturally created by the flow of the offense. The player who's doing the shooting probably isn't having much of an influence on whether that shot is there or not. It's more about the team and the pass setting them up. But if you're putting up, the 9th or 10th of those shots in a game, like if you're Steph Curry, you're probably doing a lot to create that opportunity. The counterfactual for you getting that is not, it's not somebody else would have gotten that shot. It's that you would have had some other worse shot or worse shot. So a simple way to model that would be similar to what we do with transition, where if you're up to league average volume on that play type, we probably have to index that by position because centers are going to have a lot fewer spot up threes than shooting guards are. But if you're up to that, whatever that average is, we assume below that average, that's all team created. Therefore, the right benchmark is what's the league average for that play type. But above that average, we assume that right now we assume that's all player created, some element of player skill that allows Steph Curry to get up more threes than another guard to be able to get up. And therefore the right benchmark for that is, or the right counterfactual for that is the league average half-court offensive rating, or points per possession.

If we do that, that would bring off-ball philosophically in line with how we think about on-ball and transition, but it would still leave both off-ball and transition with these kind of crude approximation for every possession of a certain play type up to exactly league average is 100% team created, and every incremental possession above that average is 100% player created. Reality is probably a lot more of a sliding scale that looks more analogous to what we do for on-ball. So the next level of upgrade to explore would be some kind of way to do the estimate the counterfactual more precisely like we do for on-ball. And then we would have a philosophically and analytically consistent approach to all play types. I don't know exactly how to do that yet, but it's something I'd like to explore. I guess before we go down that road, we should also backtest how much precision that would add versus the kind of crude approximation version. And the way to do that would be if we did if we did the crude approximation version for on-ball, how different would it be from the more sophisticated version that we have?

Last general thought is that a friend has created a website called Hoops Junkie, and has made motions of being open to the idea of hosting this set of stats on that site. So I'd want to explore what data sources do we need that Hoops Junkie does not already have to see how much of a lift it would be to do that.

Okay, that's my thoughts. Capture them for now, and then I'll capture them for now. 2, based on the context that you already have, give me your initial reactions. But I would expect we need to I have other chats and other files with context that I don't think this current chat has that I would want to bump the rest of this up against. So I'd want to document that kind of I can take to those other chats to do that.

### Follow-up (2026-12-03, verbatim)

functionally the on-ball sliding scale works how I described it, even though in the calculations we split out "value vs. average" from "how different baseline is from average" separately.

fair point on the off-ball threshold. what I would want to do is estimate how much credit the scoring player should get for their incremental volume for each level of volume. The crude version like in transition effectively says the credit is 0% below league average volume and 100% above it. We need a sliding scale, and the top end of that scale may be below 100%.

With this approach we would also need to rethink whether floor(play type PPP, half court PPP) is the right thing to do.

I'm not super worried about double counting assisted value. Let's examine it after we do the rest.

hoops junkie is hoopsjunkie.io

---

## 2. Summary of the ideas

**A. Mission statement.** BUCKETS measures how well players create offensive advantages and help their teams capitalize on them. Two premises:
- Every possession should be judged against a counterfactual: what a typical team would have produced in that same situation.
- Scoring and playmaking are two outlets for the same advantage, so they have to be measured together.

**B. Playmaking refinement.** Judge a passer by the expected quality of the shots (net of turnovers and free throws) his passes create, ideally split by on-ball / off-ball / transition. Explore whether the NBA's new shot-probability metric can be traced back to the pass that set up each shot, limited to passes that meet the potential-assist definition.

**C. Baseline refinement.** Make all play types follow the counterfactual logic that on-ball already follows.
- For off-ball (and transition), estimate a **credit curve**: for each level of a player's volume in a play type, the share of that incremental volume the player created himself. The current transition rule is a step function (0% credit below league-average volume, 100% above). The target is a sliding scale, and its top end may sit below 100%.
- Revisit the current baseline rule `max(play-type PPP, half-court PPP)` as part of this change.
- Before building the sliding version: backtest how much a sliding scale adds, by running a crude step version of on-ball and comparing it to the current on-ball method.
- Double counting of assisted value between passer and finisher: examine after the baseline work.

**D. Hoops Junkie (hoopsjunkie.io).** A friend's site might host BUCKETS. Identify which BUCKETS data sources Hoops Junkie doesn't already have.

---

## 3. Reactions so far

> Kept for the record. Section 5 overrides this section where they conflict, in particular the on-ball backtest (replaced by the two-ends test), the floor discussion, volume indexing (now a lineup-based position index), and the s(v) estimation method (now the persistence gap).

### A. Mission statement

The statement is clear. One refinement: the word "counterfactual" covers two different questions.

- **Situation difficulty.** What would a typical team score in this kind of possession? The play-type average baseline answers this.
- **Opportunity cost.** If this player hadn't used the possession, what would his team have done with it instead? The on-ball sliding scale and the transition above-average rule answer this.

The proposed baseline changes amount to moving every play type from the first question to the second. Naming the two questions explicitly in the mission statement would make that choice easier to explain on the site.

### B. Playmaking via the NBA's shot-quality metric

The metric is real. NBA.com's "Inside the Game" section (launched with Amazon for 2025-26) publishes xFG%: the probability that an average NBA player makes a given shot, built from player-tracking pose data, defender contest, and court location.

The feasibility question is granularity. Tracing xFG back to a pass needs three things at the individual-shot level:
1. xFG for each shot (not just a shooter's season average)
2. the identity of the passer on each shot, **including misses** (play-by-play only names a passer on made, assisted shots)
3. the dribble count after the catch, to apply the potential-assist rule

The public Inside the Game pages show shooter-level aggregates. If the underlying endpoint doesn't expose per-shot rows with game and event IDs, a direct pass-level metric isn't buildable from public data. Using only assisted makes would bias the result, because it would ignore every pass that led to a miss.

Two other limits:
- **History.** The model relies on pose tracking. It probably doesn't exist before 2025-26, so it couldn't feed the 2013-14 to 2024-25 seasons already on the site.
- **What xFG ignores.** It's player-agnostic. That's good for removing teammate shooting luck, which is the job PADDING_VOLUME currently does. But it undervalues a pass to an elite shooter in a spot only he can convert. It also says nothing about turnovers or free throws.

Fallbacks that use data that already exists:
- **Passing dashboard pairs.** The stats.nba.com passing dashboard (`playerdashptpass`) reports passer-to-receiver pairs, including FGM/FGA on the receiver's shots after those passes. Comparing each receiver's results off a given passer with his overall results gives a "passer lift" estimate. Noisy, and it doesn't apply the dribble rule, but it covers every season.
- **Hoops Junkie's shot pricing.** Hoops Junkie already prices every shot by expected value (location and shooter) for its JUNKIE metric. Applied to assisted makes in play-by-play, that gives an expected-value view of the shots a passer set up. It still can't see passes that led to misses.

**Cheapest next step:** spend an hour inspecting what the Inside the Game endpoint returns (fields, per-shot vs aggregated, seasons covered) before designing anything.

### C. Baselines

**On-ball (confirmed).** The on-ball method works as described: early on-ball plays replace a team's worst option, and later ones crowd out good options. The calculation splits this into two pieces: value vs. the play-type baseline, plus Floor raising PC for how far the true counterfactual sits from that baseline. Floor raising is a quadratic in on-ball plays per game (`0.1896 + 0.2274·x − 0.003175·x²`). Its slope is the sliding benchmark: the first on-ball play gets about +0.23 points of extra credit, each later play about 0.0064 less, and the extra credit reaches zero at about 36 on-ball plays per game.

**One formula for all play types.** The on-ball method and the proposed off-ball method turn different knobs, and one formula can hold both. For each possession at volume level *v*:

`baseline(v) = (1 − s(v)) · B_team + s(v) · B_alt(v)`

- **s(v)** is the credit share: the fraction of this incremental possession the player created himself. This is the curve the follow-up asks for.
- **B_team** is what the team gets from this play type when the offense produces it naturally. The play-type average is the natural choice.
- **B_alt(v)** is what the team would have gotten if the player hadn't created this possession. For off-ball, the dictation suggests half-court PPP, or something worse ("some other worse shot").

The current methods are special cases:
- **Transition:** s = 0 below league-average volume and 1 above it, with B_alt = half-court PPP.
- **On-ball:** s = 1 throughout, with B_alt sliding with volume (through Floor raising).
- **Off-ball today:** s = 0 throughout, with B_team floored at half-court PPP.

Writing it this way makes clear that the off-ball upgrade means estimating s(v). It also lets the site explain all play types with one sentence.

**Rethinking `max(play-type PPP, half-court PPP)`.** Under this formula, the floor stops being a separate rule; each part of the blend decides it.
- For the **team-created** share, the case for flooring at half-court PPP is weaker than it looks. If the offense naturally produced a below-average shot type, the alternative is the rest of that possession, with less shot clock left. That's worth less than a fresh half-court possession. Using the raw play-type average, with no floor, fits the "what would a typical team get here" logic better.
- For the **player-created** share, B_alt carries the opportunity cost directly, so no floor is needed there either.
- Which play types does this affect? Those whose average falls below half-court PPP. The current pipeline data can list them in a few minutes.
- The putbacks exception (baseline = half-court PPP) needs its own decision under the new formula.

**Estimating the credit curve s(v).** Three empirical approaches, strongest first:
1. **Team-change persistence by volume level.** For players who change teams, regress new-team play-type volume on old-team volume and on what the new team's role slot usually produces. The weight on the player's own prior volume estimates how much of the volume belongs to him. Estimating that weight separately by volume bucket traces out s(v), and the top bucket gives the ceiling (which may be below 100%). The 13 seasons already in the pipeline should give enough team changes.
2. **Variance decomposition.** Using all player-seasons, split play-type volume into a player component and a team-season component, by volume tier. The player share at each tier approximates s(v). This uses more data than approach 1 but is easier to confound.
3. **Teammate absence.** When a team's main creator misses games, does a spot-up shooter's volume fall (team-created) or hold (player-created)? This is the most direct test, but Synergy play-type data on stats.nba.com is season-level, so it probably needs a proxy built from play-by-play.

Volume should be measured per 100 possessions and compared with a role expectation. On-ball share, which the pipeline already computes, is probably a cleaner index than listed position.

The same curve-fitting approach applies to transition, which would replace its step rule.

**Backtest first.** Replace Floor raising with a crude step rule for on-ball, then compare: rank correlation of Total PC, how many top-50 players move more than a few spots, and year-over-year predictiveness (the method used for PADDING_VOLUME). On-ball volume varies much more across players than spot-up volume, so the gain measured on on-ball is probably an upper bound on the gain for off-ball.

**Off-ball play types may need separate curves.** Off-screen and handoff volume is plausibly more player-driven than spot-up volume. Cuts and roll/pop have very high averages, so whatever curve they get will move high-volume finishers a lot. That's the first thing to sanity-check in the output.

**Double counting.** Deferred until after the baseline work. When it comes up, a team-level check (sum player PC by team and compare with the team's actual points above baseline) is the simplest test.

### D. Hoops Junkie (hoopsjunkie.io)

Hoops Junkie is Glenn McComb's site, based in Melbourne. Its methodology pages say it is built entirely from play-by-play and box score data, with no proprietary tracking data, so it can compute everything the same way for the NBA and WNBA. It already computes possessions, pace, play contexts (transition, early offense, putbacks, half court, late clock), on/off, lineups, RAPM, and its own impact metric (JUNKIE).

What BUCKETS needs, by source:

| BUCKETS source | What BUCKETS uses | Does Hoops Junkie have it? |
|---|---|---|
| stats.nba.com Synergy play types (11) | play-type possessions, points, turnovers, FGM | **No.** Play types aren't derivable from play-by-play. This is the biggest gap. |
| stats.nba.com passing dashboard | potential AST, AST PTS created, secondary AST, FT AST | **No.** Tracking data. |
| stats.nba.com tracking shots | catch-and-shoot / pull-up / dribble-range FGM (for PCT_AST_PTS_IN_PA) | **No.** Tracking data. |
| stats.nba.com traditional | team, games, minutes | Yes. |
| PBPStats | offensive possessions, turnovers by type (bad pass) | **Very likely yes.** Hoops Junkie has its own possession counts and raw play-by-play, which records turnover type. |
| Cleaning the Glass | half-court PPP, OREB%, putback PPP | **Probably yes, with definition differences.** Hoops Junkie computes half-court and putback efficiency per 100 plays and uses CTG's 3-second putback window. It splits out early offense separately, so its half-court number won't match CTG's exactly. Replacing the scraped CTG values would also remove a paid-site dependency from a public site. |
| bball-index | years of experience | Probably yes, or easily added from NBA.com player info. |

**Size of the lift.** Hoops Junkie can probably replace PBPStats, Cleaning the Glass and bball-index. The three NBA.com tracking/Synergy feeds are the real gap, and they're exactly the inputs that give BUCKETS its on-ball / off-ball / transition split. That suggests two hosting models:
- **BUCKETS keeps its pipeline** (NBA.com ingest + calculations) and hands Hoops Junkie finished CSVs. Least work for Glenn; BUCKETS keeps owning the daily refresh.
- **Hoops Junkie adds NBA.com tracking and Synergy ingestion** and runs the BUCKETS calculations in its own stack. Cleaner long-term, but more work, and it moves Hoops Junkie away from its "play-by-play and box score only" design (which it uses to support the WNBA too).

The stats leaderboards were behind a bot check, so this table is based on the methodology pages, not the full stat inventory. Glenn can confirm.

### Suggested order of work

1. Endpoint check: what Inside the Game xFG% (and Gravity) actually return. (~1 hour; decides whether idea B is viable.)
2. On-ball backtest: crude step rule vs current Floor raising. (Uses data already in the pipeline.)
3. List which play types sit below half-court PPP, and decide the B_team rule.
4. Estimate s(v) for off-ball play types (team-change persistence first), then for transition.
5. Double-counting check.
6. Hoops Junkie: conversation with Glenn about the two hosting models. (Independent; can run in parallel.)

---

## 4. Questions to test in other chats

**Playmaking**
- What was the previous playmaking estimation approach, and what specifically was wrong with its results? (Which players looked wrong, and in which direction?)
- Has anyone already inspected the Inside the Game endpoint? Does it return per-shot rows with game/event IDs?
- Does any existing work link passers to missed shots (for example, through tracking or PBPStats)?

**Baselines**
- Where did the "90 on-ball possessions per team" figure and the on-ball efficiency distribution come from? Could the same research method estimate B_alt for off-ball?
- How were the Floor raising coefficients fitted, and on which seasons?
- Was the `max(play-type PPP, half-court PPP)` floor ever justified in writing? What was the reasoning?
- Is there player-movement (team change) data already assembled across seasons?

**Mission / site**
- Is there existing site copy that explains the methodology? The mission statement above may need to replace or reconcile with it.

**Hoops Junkie**
- Would Glenn rather receive finished CSVs or ingest NBA.com tracking/Synergy data himself?
- Does he want the BUCKETS numbers to match his own play-context definitions (e.g. half-court PPP excluding early offense)?
- Does Hoops Junkie compute a lineup-based position estimate? (Candidate source for the position index, section 5.)

---

## 5. Decisions (2026-12-03 discussion)

### How on-ball actually works today (from reading the code)

- ~~On-ball play types very likely average below half-court PPP, so the floor binds.~~ **Corrected by the step 1 audit (`playtype_baseline_audit_results.md`):** ISO and PnR BH average almost exactly half-court PPP (pooled gap −0.001 and +0.002; the floor binds in only some seasons, by tiny amounts). Post-Up sits above it. So for on-ball, B_team ≈ B_alt, and it barely matters whether on-ball possessions count as team-created or player-created. The formula is consistent with on-ball automatically. The floor only binds materially for **Misc** (average 0.71, every season, about 1 point per team per game) and **never binds for any off-ball play type**.
- Floor raising adds a volume-dependent adjustment on top. Its sliding comes from a displacement assumption: a player's on-ball plays displace the league's worst on-ball options first (pooled supply curve sorted by on-ball rORTG). It is recentered so the average qualifying on-ball player (Poss ≥ FR_MIN_POSS) gets zero, so the intercept has no effect.
- On-ball and off-ball slide on different knobs: on-ball through B_alt (whose possessions you displace), off-ball/transition/putbacks through s (whether you created the possession). "Consistent" means one formula, not one curve shape.

### The formula, for every play type

`baseline(v) = (1 − s(v)) · B_team + s(v) · B_alt`

| Play types | B_team (team-created share) | B_alt (player-created share) | s(v) |
|---|---|---|---|
| On-ball (ISO, PnR BH, Post-Up, Misc) | — | half-court PPP, plus floor raising | 1 throughout. **Unchanged.** |
| Off-ball (Spot-Up, Off Screen, Handoff, Roll and Pop, Cut/Open Rim) | the play type's own league average, **no floor** (moot in practice: every off-ball average is above half court in every season) | generic half-court possession (CTG_HC_PPP) | sliding curve, fitted per play type |
| Putbacks | putback league average | generic half-court possession | sliding curve, fitted separately (expected to rise faster than spot-ups) |
| Transition | transition league average | generic half-court possession | sliding curve (replaces today's step rule) |

- **v** is the player's volume in that play type per 100 possessions, measured against the volume **expected for their position** (see below).
- **s(v)** is the share of each incremental possession at volume v that the player created. It rises gradually with v, and its top end may be below 100%.
- **The step function (s = 0 up to expected volume, 1 above) is never the shipped method.** It only appears as a reference point in the two-ends test.
- Putbacks change meaningfully: today every putback is judged against half-court PPP (s = 1). Under the new rule, a typical big's expected putbacks are judged against the putback average (~1.11), so bigs' Crash PC will drop. That is intended. Check it first in the output.
- Transition may also need a team-style adjustment to expected volume (pace and how hard the team runs). Decide this from the two-ends test results.

### Position index (for expected volume)

- Use a lineup-based effective-position number from 1.0 (pure point guard) to 5.0 (pure center): a measure of where a player naturally sits on the floor given who they play next to. That determines which off-ball chances they "naturally" get (shooting guards: many spot-ups; centers: few spot-ups, many putbacks and rolls).
- Not listed position, and not the player's own play-type mix (that would absorb the player-created volume we want to credit).
- Source search order: Cleaning the Glass → bball-index → PBPStats → Hoops Junkie → Basketball-Reference position estimate → build our own from lineups (last resort; big lift).

### Testing before fitting: the two-ends test (replaces the on-ball backtest)

Points created is linear in s for each possession, so any sliding curve's results land between two reference versions:
- **Low end:** s = 0 everywhere (every possession is team-created).
- **High end:** s = 1 for all volume above position-expected (the step rule).

Compute both for each play type. Where rankings barely change between them, fitting a curve isn't worth it. Where they change a lot (expected: cuts, roll/pop, putbacks), fit the curve. The on-ball crude-vs-sliding backtest was dropped because on-ball slides on a different knob and its result wouldn't transfer to off-ball.

### Estimating s(v): the persistence gap

Compare year-over-year volume (above position-expected) for players who stayed on the same team with players who changed teams. Stayer persistence comes from player + team; mover persistence comes from the player only. Their ratio, by volume bucket, traces out s(v); the top bucket gives the ceiling. Comparing the two groups also corrects for small-sample noise, which a plain regression would misread as "team-created."

### Playmaking

- The previous results aren't available. Instead, pull the current playmaking leaders and laggards so the user can react to who looks wrong. That defines what a new approach has to fix.
- Separately, check what the NBA's Inside the Game shot-probability data (xFG%) returns before designing anything.

### Deferred

- Double counting of assisted value: after the baseline work.
- Hoops Junkie: independent; a conversation with Glenn.
