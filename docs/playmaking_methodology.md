# Playmaking methodology

How BUCKETS measures a player's passing, in every season. Regular season unless noted; the playoffs are at the end.

Status labels: **built** (in the pipeline today), **decided** (agreed, not built), **proposed** (awaiting a decision), **open** (logic not yet agreed).

---

## 1. What we're measuring, and why

**A passing play** is a pass that leads to a shot within one dribble, a pass that leads to a shooting foul within one dribble, or a bad pass that's turned over. These are the passes where the passer created the chance. Anything after two or more dribbles is the shooter's own creation.

**Passing quality** is the quality of the chances he created, regardless of whether his teammate made or missed the shot, and as far as possible regardless of how good a shooter that teammate is. When we can't see shot quality directly, we use his teammates' actual results, padded toward a target. That knowingly includes some shooter skill and luck, but it's the best estimate the data allows. Any replacement has to be a better way to reach the same aim.

**Principles that apply throughout:**
- Measure the same things in every season. Only the data, and so the precision, changes.
- Measure real differences between players wherever the data shows them. Use league averages only where there's no real variation, or no better option.
- When several settings (such as padding amounts) are about equally accurate, choose the one that keeps the most variation between players. "About equally accurate" means the gap to the best is no larger than that gap's own uncertainty (one standard error, resampling players), not a fixed percentage.
- Each step must be explainable in basketball terms.

---

## 2. The pieces, and how they add up to Playmaking rPC

### Step 1: Passing plays

| Piece | What it counts |
|---|---|
| Shots after his passes | Passes followed by a shot, made or missed, within one dribble (NBA.com's potential assists) |
| Fouled passes | Passes followed by a shooting foul on a missed shot within one dribble (NBA.com's free-throw assists). And-ones are already shots |
| Bad passes | Bad-pass turnovers, including out of bounds (play-by-play) |
| Receiver turnovers | Passes the receiver turned over instead of shooting (lost the ball, travelled, an offensive foul), at the league's rate, not his receivers' actual turnovers. Not bad passes, and not his turnovers |

Passing plays = shots after his passes + fouled passes + bad passes + receiver turnovers.

Receiver turnovers (decided 2026-12-17). Why: a pass that sets up a shot can also end in the receiver's turnover, and leaving those out overstated what a passing play is worth next to a scoring play, whose turnovers count. Whether his receivers are turnover-prone isn't up to him, so we use the league's rate. Each one is a passing play worth no points that also costs the turnover penalty (the putback chance lost), the same value as any turnover. The rate per completed pass in each context comes from the receivers' own plays: turnovers that weren't bad passes, over possessions that ended in a shot or a foul.
- Connective: the catch play types (spot-up, off-screen, handoff, cut, roll/pop).
- Transition: transition turnovers that weren't bad passes.
- On-ball: the connective rate scaled for each kind of on-ball pass (Synergy, counted the same way: about 0.69 after isolations and post-ups, 1.01 after pick-and-rolls), weighted by his mix of passes out of each. His mix: Synergy's counts where they exist, else his own possessions of each kind × the league's passes out per possession. Seasons without full Synergy on-ball files use the nearest season that has them.
- Not weighted by shot distance: heavy passers' rim share (31–48% of assisted makes) moves the rate only 5.3–5.8%.
- Rates by season (regular season): on-ball 4.2–5.2% and connective 4.5–5.5% from 2013-14; after the early re-filing, on-ball 4.6–5.5% and connective 5.3–6.3% from 2005-06 to 2012-13 (highest in 2006-07, the season with the most real turnovers); transition 6.4–8.1%. Playoffs run a little lower. Before the re-filing the early rates were lower (on-ball 3.1–5.0%, connective as low as 4.0%) and 2005-06 transition was 9.5%, because of scorekeeping, not basketball: Synergy filed more turnovers as Misc, so its catch plays were short of turnovers (section 3). Re-filing them (decided 2026-12-18) fixes the play types themselves, so these rates follow.

### Step 2: Passing points

| Piece | Value |
|---|---|
| Made shots after his passes | 2 or 3 points each, only the part within one dribble |
| And-one free throws on those shots | The league's points per and-one free throw (about 0.74), not his shooter's result |
| Fouled passes | The league's points per foul trip after a missed shot (about 1.6), not his shooter's result |

**The part within one dribble:** NBA.com's assist points count every assist, but potential assists count only shots within one dribble. So only that share of his assisted points counts. The league share comes from NBA.com's tracking (about 85–91% of made-shot points). From 2015-16 his own share comes from the play-by-play's dribble words, adjusted for each arena's scorekeepers and padded by 500 points toward his predicted share (built). Before 2015-16 he gets his predicted share.

### Step 3: Points per passing play, padded

His actual points per passing play (excluding bad passes) are pulled toward a target, as if he'd made extra passes at the target's value:
- **Before 2025-26:** 800 passes at the league average (built; re-chosen by the rule above on 2013-14 to 2024-25, best 1000; 700 and lighter are measurably worse).
- **From 2025-26:** 600 passes at his own shot-quality estimate. That comes from NBA.com's xFG on the shots he set up, after taking out his shooters' part of their shot quality.

The league's passers gain overall from padding, because passers with few passes are mostly below the target. A padding adjustment takes that gain back out, so passing nets to zero across the league.

### Step 4: On-ball, connective and transition passing

**Built (2013-14 on): a three-way split** (replaced the two-bucket regression):
- **On-ball:** passes out of his own isolation, pick-and-roll or post-up. Judged against the on-ball average.
- **Connective** (site row "Off-ball: Connect"): every other half-court pass, treated as an off-ball play type. Baseline is its own league average. Passes beyond what's expected for his position are partly his doing, and that share is valued against the on-ball average. It leaves the on-ball average and isn't an on-ball play for the on-ball volume part or on-ball creation usage; it counts in off-ball usage. A drive-and-kick off a closeout and a handoff he gives land here.
- **Transition:** against the transition average, as now.
- **Counts where they exist:** the split is of his completed passes. On-ball = 0.883 × Synergy's shots after his on-ball passes; transition = Synergy's transition assists, each standing for 1 ÷ the make rate on transition shots after a pass; connective = his shots after passes minus the two. His fouled passes are split like his shots after passes. Synergy's possessions after his on-ball passes end in the receiver's shot, foul or turnover, so its turnovers there are the receivers', not his bad passes (decided 2026-12-15; before, they were counted as his on-ball plays and bad passes).
- **Where they don't** (2024-25 on, and 2023-24 after March 20): predict all three separately from what's observed (on-ball: his isolation, pick-and-roll and post-up possessions and his total; transition: his fast-break assists in the play-by-play, his transition possessions and his total; connective: his total, his off-ball play types and his position), fitted on 2020-21 to 2023-24, then take each one's share of his total. Inputs: on-ball: his isolation, pick-and-roll and post-up possessions, total, assists, dribbles, front-court touches, passes made; transition: fast-break assists (play-by-play), transition possessions and turnovers, total, defensive rebounds, steals, passes made; connective: total, his spot-up, off-screen, handoff, cut and roll possessions, position, dribbles, front-court touches, passes made, elbow touches, elbow-touch passes, paint-touch passes. Drives, post touches, all touches and seconds of possession are left out: NBA.com's counts of them step at 2024-25. Decided: the predicted shares are of his completed passes, stretched around the league shares so they vary as much as Synergy's real shares, then rescaled. The stretch is on the log-odds scale, so a low share gets lower but never reaches zero (a straight stretch set some heavy passers' on-ball, transition or connective share to exactly zero: 12 players with 150+ assists in 2024-25). Each raw share is first held within 7% to 93%, the lightest floor within one standard error of the best held-out accuracy (8–9%); after stretching the lowest shares are about 3%. Fitted on 2020-21 to 2022-23: on-ball ×1.35, transition ×1.40, connective ×1.34 in log-odds. Tested on 2020-21 to 2022-23, each season predicted from the other two: share miss 8.6% (straight stretch 8.9%, unstretched 8.1%) (decided 2026-12-15).
- **Bad passes, every season:** transition from NBA.com (his transition turnovers that are bad passes). His half-court bad passes are split between on-ball and connective by his own play-type turnovers, with the same estimate the scoring side uses to set bad passes apart (each play type's turnovers less its non-pass share): on-ball = those in his isolations, pick-and-rolls and post-ups, over those in his half-court play types other than Misc. Misc possessions are unclassified, so their bad passes are split like the rest. League-wide that puts about 18% of on-ball passing plays as bad passes and about 9% of connective (decided 2026-12-15). His play-type evidence is noisy (the non-pass share is the league's, and a center's evidence may be a handful of post-up turnovers), so it's padded toward his expected share: his completed on-ball and connective passes, each times the league's bad-pass rate there. The padding is 25 of his play-type bad passes, the lightest within one standard error of the best (35) at predicting his next season's split, 2005-06 to 2025-26; his evidence alone and the expected share alone both predicted worse (decided 2026-12-15).
- **Quality:** one padded quality per passer, each category scaled by its league average relative to the others. A transition pass is worth the league's ratio of transition to half-court points per play (NBA.com transition, half court counted from the play-by-play). A connective pass is worth Synergy's ratio of points per possession on catch plays not set up by an on-ball pass to points per possession after an on-ball pass (0.957–0.982 by season, 2013-14 to 2023-24; their average, 0.968, after). The ratios compare completed passes: his bad passes in each kind are set apart first, so a kind where he throws more bad passes doesn't get more points per completed pass (decided 2026-12-15; before, the ratios were applied to plays including bad passes). Tested and not used (2009-10 to 2023-24, against Synergy's points after each passer's on-ball passes): tilting his on-ball rate by his own on-ball results (real variation is about 2% of his on-ball rate, and it moves points between kinds without changing his total), and shifting each kind's rate with how far his share of passes in it is from the league's (every factor predicted worse than none).
- **Connective volume** (built): expected connective plays by position (1.15 × the league rate at point guard, 0.85 at small forward, 1.20 at center) and his share of the gap, 0.75 (uncertainty 0.17), from movers against stayers (`scripts/analysis/fit_connective_volume.py`).
- **Playoffs:** his regular-season shares of the three.

### Step 5: Compare with the baseline

- **On-ball passing:** his padded points on on-ball passing plays, minus the turnover penalty on bad passes and receiver turnovers. Compared with the same number of plays at the on-ball average (all on-ball plays: ISO, pick-and-roll ball handler, post-up, misc and on-ball passing), including its expected turnovers. Bad passes and receiver turnovers count as plays worth nothing, and each also costs the turnover penalty (the putback chance lost).
- **Connective passing:** the same, against the league's connective average. The share of his connective volume above what's expected for his position is compared with the on-ball average instead.
- **Transition:** the same comparison, against the league's transition average. The share of his transition volume above what's expected for his position is compared with the on-ball average instead.
- **On-ball volume part:** a player who runs more on-ball plays than an equal share takes his teammates' weakest options, and gets credit for that. A player who runs fewer gets the opposite. This is split between scoring and passing by his share of on-ball plays. Decided and built: with connective passing out of on-ball plays, the curve and share were refitted by the same script (share 0.91, was 0.93; spread of the volume part 0.52 per 75, was 0.30). In 2022-23 this moves Total rPC per 75 typically 0.25 (0.07 with the old curve): players whose passing was on-ball volume and is now connective drop (Draymond Green −0.83), high-volume on-ball scorers rise (Booker +0.58). Accepted as the consequence of treating connective passing as off-ball. On-ball rORTG keeps the volume part, so players who rarely have the ball can show very low values (Nicolas Batum 2022-23: −288 on 0.23 on-ball plays a game); decided to keep the 10-play minimum, since these values are the volume charge, not luck.

**Playmaking rPC = on-ball passing value + connective passing value + transition passing value + the passing part of the on-ball volume part.**

---

## 3. Data by season, and its quirks

| Seasons | What we have for passing | Quirks |
|---|---|---|
| 2005-06 to 2008-09 | Play-by-play (assister named on each make; shot descriptions, bad passes), your Synergy archive | Synergy is missing games: 88–91% of box-score assists, 93–95% of shots (98.6–99.3% in 2008-09). Its files for passes out of isolation, pick-and-roll and post-ups are incomplete. Dribble words appear on 7–17% of shots, against 16–25% from 2013-14 |
| 2009-10 to 2012-13 | Same, with Synergy complete (about 99.5% of shots from 2010-11) | No NBA.com tracking: no potential assists, free-throw assists or assist points |
| 2013-14 to 2016-17 | NBA.com tracking (SportVU): potential assists, free-throw assists, assist points; play-by-play; Synergy | Potential assists include fouled passes. Assist points include the free throws of free-throw assists (about 1.5 each) and the made and-one free throw. Passers' own dribble shares from 2015-16: before that, one half of a passer's season doesn't predict the other half |
| 2017-18 to 2018-19 | Same, tracked by Second Spectrum | NBA.com's free-throw assists are about half the usual count (4.7% of assists, against about 10%). The play-by-play shows as many shooting fouls after missed shots as usual, and the partial count still ranks passers normally (year-to-year correlation 0.48 and 0.44). Decided: each passer's count is scaled up by one factor per season (2017-18 ×2.00, 2018-19 ×2.07), so the league's free-throw assists per foul trip after a missed shot equal 2016-17 and 2019-20's (0.318) |
| 2019-20 to 2023-24 | Same | 2019-20's play-by-play was refetched (69 games had been saved in a broken format). Synergy's archive ends March 20, 2024. From 2023-24 scorekeepers credit more assists: assists per make jump from 0.603 to 0.635 and stay there. The new assists are on shots the shooter created (assisted share of mid-range makes and makes with a dribble word up about 5 points, threes and plain catch shots about 1), in 25 of 30 teams at once. Already absorbed: the league share within one dribble counts them as after more than one dribble (one-dribble assisted makes stay at 0.517 of all makes in 2022-23 and 2023-24), and each passer's own share drops them through the dribble words. No correction needed |
| 2024-25 | Same, without Synergy | Potential assists no longer include fouled passes. NBA.com counts about 8% more potential assists for the same shots: against the box score's attempts, shots after a pass go from 0.491 of all attempts in 2023-24 to 0.529 (0.533 in 2025-26), in step with NBA.com's tracking recording 7.5% more attempts within one dribble, while assists per make stay flat (0.635 to 0.637). The typical heavy passer's potential assists per assist rise 8%. It persists: 0.535 in 2026-27 to date (64,516 attempts). Free-throw assists exist only in season totals, not by game or date |
| 2025-26 on | Same, plus xFG for every shot | Assist points no longer include the made and-one free throw. One game's potential assists (Celtics–Heat, April 1, 2026) were revised to impossible values; our ingest restores the originals. 2025-26 play types are missing each team's last 2–5 games (fetched again in December 2026: NBA.com still lacks them). Built: the play-type fill scales each team's play-type totals and its players' listed rows up for the missing games, so filled play types match the box score |

**Early turnovers re-filed (decided 2026-12-18).** Synergy's archive filed more turnovers as Misc than today's scorekeeping, and fewer on catch plays. Its totals still match the box score; the turnovers sit on the wrong plays. Real turnovers that weren't bad passes (box score less bad passes) ran 8.0–9.4 per 100 possessions in 2005-14, against 6.6–7.3 from 2015-16. Misc held 30–40% of play-type turnovers in 2006-13, against 24–25% from 2015-16, and catch plays only 17–30% of the real ones, against a steady 35–36%. Players who almost only catch had about the same real turnover rate early (5.1% of possessions against 4.7%), with a third or more of them filed as Misc. Heavier use of isolations and post-ups explains a third to a half of the extra early turnovers; the rest is a higher turnover level.

So, from 2005-06 to 2012-13 (regular season and playoffs; every play-type row is Synergy's), staging (scripts/stage/refile_turnovers.py) brings each catch play type up to today's turnover rate (NBA.com, 2013-14 to 2022-23) × the season's level: its real non-pass turnovers per possession over today's, with the part its play mix explains taken out (1.04–1.21). Each player is owed his share of each type's shortfall by his share of its possessions, and gives it from his own over-filed turnovers (Misc; isolations and transition in the 2005-06 regular season, whose Misc rate is today's but isolations ran 17.9% and transition 14.5%). A player gives no more than he has there; everyone else's share scales up slightly so the league total holds. Possessions move with the turnovers, so his points, shots and totals don't change. Regular season: 808–3,211 turnovers a season, catch rates from 4.8–6.4% to 7.0–7.8% (today 6.9%).

Effect: on-ball turnovers fall and off-ball turnovers rise by the same amount. The league's on-ball average rises (2007-08: 0.826 to 0.850 net points per play), so high-volume on-ball players lose and catch-heavy players and bigs gain: in Total rPC per game the middle 80% of players move −0.13 to +0.10 (2007-08), Chris Paul 2007-08 −0.43, Bruce Bowen +0.19.

**Playoffs:** NBA.com's tracking covers every playoffs from 2013-14. Your Synergy archive has the playoffs from 2005-06 to 2021-22, except 2016-17's transition-assist file.

---

## 4. Method by season

### Passing plays

| Seasons | Shots after his passes | Fouled passes | Bad passes | Half court vs transition |
|---|---|---|---|---|
| 2005-06 to 2008-09 | Built: Synergy's on-ball pass files count far fewer passes before 2009-10 (on-ball shots per assist 0.35–0.43, against 0.67–0.85 after; isolation pass-outs nearly absent), a recording change. So his chances come from his assists alone (each = 1 ÷ his shooter's make rate, as below), never below his counted on-ball shots. League level set as below | Built: estimated, as below | Built: play-by-play | Built: transition counted (Synergy's transition share of his assists × his box-score assists); the half court split by the predictions, his on-ball share never below Synergy's count |
| 2009-10 to 2012-13 | Built: each assist = 1 ÷ his shooter's make rate on that kind of shot (shots without a dribble word, topped up to 200 shots at the league rate), plus Synergy's counted shots after his on-ball passes (scaled up for games Synergy missed). Each part scaled to fit NBA.com's real counts in 2013-14 to 2016-17. The league level is then set to the season's box-score assists × 1.786, NBA.com's era-corrected shots after a pass per assist in 2013-14 to 2022-23 (steady at 1.70–1.85), and shared out in proportion to the estimate. Why: the estimate's own level drifted 6% between 2013-17 and 2017-23 as shooting changed, while the real count per assist didn't; it tells passers apart well (typical miss 4–6.5%) | Built: his chances × his shooters' Synergy foul rate on catch plays (cuts, rolls, spot-ups, off-screens, handoffs; topped up to 50 possessions at the league rate), scaled to fit NBA.com's real counts in 2013-14 to 2016-17. Synergy's counts after his on-ball passes aren't used: they made the estimate worse. League level: the season's shooting-foul trips after a missed shot (play-by-play) × 0.305, NBA.com's credited free-throw assists per such trip in 2013-14 to 2022-23. Why trips, not assists: shooting fouls were more common early (10.5% of attempts in 2005-06, about 8.5% in 2013-17), and setting the level from assists left early seasons 15–30% short; this is the anchor 2017-18 and 2018-19 already use | Built: play-by-play | Built: three-way split (step 4), Synergy counts (on-ball scaled up for games Synergy missed; transition = Synergy's transition share of his assists × his box-score assists, since Synergy kept its own assist count before 2010-11) |
| 2013-14 to 2023-24 | Built: potential assists minus fouled passes (they're inside potential assists); 2013-14 to 2016-17 potential assists × 0.92 (SportVU counted more) | Built: free-throw assists (already inside potential assists). 2017-18 and 2018-19: built, his credit uses his count scaled up (×2.00 and ×2.07); taking free-throw points out of NBA.com's assist points still uses the partial count, since that's what they hold | Built: play-by-play | Built: three-way split (step 4), Synergy counts to March 20, 2024, then predicted |
| 2024-25 on | Built: potential assists × 0.94 (NBA.com's count from 2024-25 runs higher for the same basketball) | Built: free-throw assists, added as plays | Built: play-by-play | Built: three-way split (step 4), predicted |

### Passing points and quality

| Seasons | Made shots within one dribble | And-one free throws | Fouled-pass free throws | Quality estimate (padding) |
|---|---|---|---|---|
| 2005-06 to 2012-13 | Built: points on assisted makes from the play-by-play × his predicted share within one dribble. His share is predicted from where his assisted makes were, how catch-first his shooters are (Synergy) and how many of his assists came from on-ball passes (fitted on 2015-16 to 2022-23), and scaled so the league's total matches the league share. The league share comes from the same calculation as from 2013-14 (each play type's makes × its assumed mix of catch-and-shoot, one-dribble and longer makes), run on Synergy's play-type counts for each season, with transition's catch-and-shoot share fixed at its 2013-14 to 2016-17 average (it needs tracking) | Built: counted from the play-by-play (the passer is named) × league value | Built: estimated fouled passes × league value | Built: 700 passes at the league average (chosen by the rule above). No stretch: a stretch fitted so early-style passers vary as much as full data comes out at 0.98 (it was 1.3 before the league level was set from assists and the paddings were re-chosen). Check (2013-14 to 2022-23 built the early way against full data): Playmaking rPC per game correlates 0.95–0.99 within each season, and the top 30 passers' gap is -0.18 to +0.21 per game. From 2005-06 to 2008-09 the share model drops its on-ball input (as from 2024-25), and connective passing's value relative to on-ball uses the default ratio, since both rely on the on-ball pass files. Tested and not used: pulling toward the kinds of shots he created, his on-ball edge, and teammates' shooting lift with him on the floor, since none changed who ranks where |
| 2013-14 to 2014-15 | Built: NBA.com assist points minus the free throws inside them (free-throw assists × league trip value, made and-one free throws from the play-by-play) × his predicted share (built; as before 2013-14), since the dribble words can't separate passers in these seasons; it is closer to passers' measured shares from 2015-16 on (typical miss 0.021 against 0.025) | Built: play-by-play count × league value | Built: free-throw assists × league value | Built: 800 passes at the league average |
| 2015-16 to 2024-25 | Built: as above, × his own share within one dribble (measured from dribble words, padded with 500 assisted points toward his predicted share); better on both padding tests (odd/even games 0.0654 against 0.0691; season to season 0.0621 against 0.0628) | Built: as above | Built: as above | Built: 800 passes at the league average |
| 2025-26 on | Built: NBA.com assist points minus free-throw assists' free throws (and-one free throws are no longer inside) × his own share (padded toward his predicted share, as above) | Built: as above | Built: as above | Built: 600 passes at his xFG shot-quality estimate, with his shooters' part taken out |

### Playoffs (built, 2013-14 on)

- Same plays and points as the regular season.
- His share within one dribble and the league's free-throw values come from the regular season, since a playoffs has too few cases.
- **Padding:**
  - Before 2025-26: 800 passes at his regular-season padded rate × his opponents' defensive strength, scaled so the average equals the playoffs' league rate.
  - From 2025-26: 600 at his playoff shot-quality estimate.
- Early seasons (2005-06 to 2012-13): decided to include them, after the regular season, under the same five playoff rules (docs/playoffs_plan.md). Decided:
  - **Three-way split:** built: Synergy's own playoff counts wherever they exist (2005-06 to 2021-22), as measured; this also replaces regular-season shares in the 2013-14 to 2021-22 playoffs (they move by 0.07–0.11 Playmaking rPC per game on average). Where a count is only a floor (2005-06 to 2008-09's on-ball files), his regular-season shares split the half court.
  - **Play types:** built: Synergy's playoff rows, the same way as the regular season: every row before 2013-14; from 2013-14 the rows NBA.com doesn't list, or where NBA.com's row misses games Synergy's covers. Regular-season shares from 2022-23 on. Checked on 2013-14 to 2021-22: Synergy's playoff assists are 98.8–99.7% of the box score (passers with 30+ assists: median 100%). The playoff files have no two/three split (threes from eFG%) and swap the two transition file names; 2016-17 has no transition play file (its assists file is there).
  - **Scaling of chances and fouled passes:** the regular season's fit shares them out between passers. Checked on 2013-14 to 2021-22 playoffs: about 5% high overall (0 to +12% by season), typical miss within a season about 7%. Decided: early playoff chances match NBA.com's real playoff counts on average. Built the same way as the regular season's level: each playoffs' assists × 1.772 (NBA.com's playoff shots after a pass per assist, 2013-14 to 2022-23), and its foul trips after a missed shot × 0.306. This replaces the single factor, with the same aim. A uniform overcount cancels in passing compared with passing, but not where passing plays are mixed with scoring plays (the on-ball average, connective and transition baselines), and it inflates Plays and creation usage.
  - **Shooters' foul rates in the fouled-pass estimate:** their regular-season rates (a playoffs has too few plays per shooter).
  - **Shooter make rates in the chance count:** whichever top-up gets closest to NBA.com's real playoff potential assists, 2013-14 to 2022-23 since the count is meant to recover the actual number of chances. Result: his regular-season rate × (playoff ÷ regular-season league rate for that kind of shot), topped up to 200 shots (typical miss 7.8%, 5.6% for 100+ assists, against 8.4% and 7.2% with the playoffs' league rate).
  - **Stretch:** none. Rechecked with the regular season unstretched: 2013-14 to 2021-22 playoffs built the early way vary 1.02 times as much as full data (0.94–1.14 by playoffs; players with 4+ games), and correlate 0.93–0.96 with it.

---

## 5. Open decisions, in order

Decided for building the predicted share within one dribble:
- From 2024-25, his shooters' catch-first share comes from NBA.com's play types (spot-up, cut, roll man, off-screen against isolation, pick-and-roll ball handler, post-up, handoff); before that, from Synergy. The on-ball input is dropped from 2024-25 (weight 0.04).
- A passer's mix of assisted shots is pulled toward the league's mix by a number of assisted makes, so a passer with few assists gets a prediction near the league's. Built: 50 assisted points, chosen by the padding rule (one standard error).

Also decided:
- Final check against 2013-14 on: no pass mark set in advance; we look at the results and then decide.
- Early playoffs: included, after the regular season is built and checked.
- xFG padding from 2025-26: stays 600 until 2026-27 is complete, then re-chosen by the rule on the year-over-year test (with only part of 2026-27, the test was too noisy: it allowed 200, best 400; odd/even games gave 600).
- Potential assists across tracking eras: one factor per era, so each era's average camera count of shots after a pass ÷ Synergy's catch-play share of attempts matches 2017-18 to 2023-24's (the only witness steady inside that era). ×0.94 from 2024-25 on (about 6.5 of its 8% jump is counting), ×0.92 for 2013-14 to 2016-17 (SportVU). Changes within an era stay as real. The early chance count is refitted to the corrected level.
- How far back: from 2005-06. Where Synergy is missing games (2005-06 to 2009-10), each player's Synergy counts are scaled up by how much of his season Synergy saw (his box-score shots ÷ Synergy's). Checked: the missing games cluster by team (some teams 85% covered in 2005-08, others complete), which the per-player scale-up handles.

Padding amounts, re-chosen by the same rule when built: the shooter top-up in the chance count (200 shots), the foul-rate top-up (50 possessions), the shooters' catch-first share (20), the xFG estimate's extra makes (50), thin passers' shot mix, and the play-type fill's padding (FILL_PADDING_POSS). The one-dribble share's 500 toward the prediction was re-checked and stands.

Built: 2013-14 on (padding 800, potential-assist era factors, 2017-19 free-throw scaling, predicted one-dribble share, three-way split with Off-ball: Connect, on-ball volume refit) and the early regular seasons, 2005-06 to 2012-13. Built: the early playoffs, 2005-06 to 2012-13. Next (decided, 2026-12-14): revisit the split of assists by on-ball, connective and transition (today shared out by passing points; Synergy counts transition assists and shots after on-ball passes directly, 2005-06 to 2021-22) and the other box-score numbers by context, with the data we now have. Assists by context use the box score's count in every season (NBA.com's passing table misses a few games for about 60 players a season before 2025-26).
