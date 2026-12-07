"""
scripts/analysis/playmaking_leaders.py

Step 7a of docs/2026-12-03_baseline_refinement_plan.md: Playmaking rPC/75 leaders and laggards
(qualified, Poss >= 600) with the inputs that drive the number, so the user can mark who looks
wrong.

Output: docs/playmaking_leaders.md
Analysis only. Does NOT modify build_season.py.
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
import scripts.calculate.shot_quality as sq
from scripts.calculate.config import build_config

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "playmaking_leaders.md")
POSS_MIN = 600
N = 25


def season_table(season: str) -> tuple[pd.DataFrame, dict]:
    raw = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular")
    df = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    with open(os.path.join(raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as f:
        cfg["PCT_AST_PTS_IN_PA"] = json.load(f)["values"]["PCT_AST_PTS_IN_PA"]
    df = bs.compute_scoring_share_of_tov(df)
    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr_agg = bs.phase2_transition(df, cfg)
    shot_q = None
    if season >= cfg["XFG_FIRST_SEASON"]:
        shot_q = sq.shot_quality_estimate(sq.load_shot_quality(os.path.join(raw, "nba_shot_quality.parquet")), cfg)
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg, shot_quality=shot_q)
    pt3b = bs.phase3b_passing(pt3a, agg3a, tr_agg["TR_PPP_RATIO"], cfg)

    stg = df.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    t = pt3b.set_index("PLAYER_ID")
    t = t.join(stg[["nba_pass__AST", "nba_pass__POTENTIAL_AST", "pbp__OffPoss"]])
    csv = pd.read_csv(os.path.join(REPO_ROOT, "assets", "data", "season", f"league-table-20{season.split('-')[1]}.csv"))
    csv = csv.set_index(csv["Player"].map(t.reset_index().set_index("Player")["PLAYER_ID"].to_dict()))
    t = t.join(csv[["Tm", "Playmaking rPC/75", "Playmaking Plays/75", "% Playmaking", "Total rPC/75 (floor raising adj.)",
                    "Possessions"]], how="inner")
    p75 = 75 / t["Possessions"]
    out = pd.DataFrame({
        "Player": t["Player"], "Tm": t["Tm"], "poss": t["Possessions"],
        "pc75": t["Playmaking rPC/75"],
        "hc75": t["hc_playmaking_pab"] * p75,
        "tr75": (t["Playmaking rPC/75"] - t["hc_playmaking_pab"] * p75),
        "plays75": t["Playmaking Plays/75"],
        "pot75": t["nba_pass__POTENTIAL_AST"] * p75,
        "ast75": t["nba_pass__AST"] * p75,
        "tov75": t["playmaking_tovs"] * p75,
        "pppa": t["actual_pppa"], "padded": t["pppa_padded"],
        "pct_pm": t["% Playmaking"],
        "tot75": t["Total rPC/75 (floor raising adj.)"],
    })
    out = out[out["poss"] >= POSS_MIN].copy()
    blank = int(out["pc75"].isna().sum())   # no on-ball rows, so Playmaking PC is blank on the site
    out = out.dropna(subset=["pc75"])
    out["rank"] = out["pc75"].rank(ascending=False, method="min").astype(int)
    out["tot_rank"] = out["tot75"].rank(ascending=False, method="min").astype("Int64")
    meta = {"LG_AVG_PPPA": agg3a["LG_AVG_PPPA"], "HC_PPP_w_tov": agg3a["HC_PPP_w_tov_penalty"],
            "TR_PPP_RATIO": tr_agg["TR_PPP_RATIO"], "PCT_AST_PTS_IN_PA": cfg["PCT_AST_PTS_IN_PA"], "n": len(out),
            "blank": blank}
    return out, meta


def main() -> int:
    ap = argparse.ArgumentParser(description="Playmaking rPC/75 leaders and laggards.")
    ap.add_argument("--seasons", nargs="+", default=["2024-25", "2025-26"])
    args = ap.parse_args()

    L = []
    a = L.append
    a("# Playmaking leaders and laggards")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/playmaking_leaders.py`  ")
    a("**Plan step:** 7a of `docs/2026-12-03_baseline_refinement_plan.md`  ")
    a(f"**Data:** regular season, qualified players (Poss ≥ {POSS_MIN}). Per 75 of the player's possessions.")
    a("")
    a("## How Playmaking PC is calculated")
    a("")
    a("- **Playmaking plays** = potential assists + 20% of free-throw assists + bad-pass turnovers.")
    a("- **Playmaking points** = assist points created × the share of assisted points that came on shots with "
      "one dribble or fewer + 1.7 × free-throw assists.")
    a("- **PPPA** = playmaking points ÷ playmaking plays (turnovers excluded). **Padded PPPA** adds 400 plays at the "
      "league average, which pulls low-volume passers toward average. From 2025-26 on it adds 600 plays at the "
      "passer's own shot-quality estimate instead (from NBA.com's xFG on the shots he assisted).")
    a("- Playmaking plays are split into half court and transition with a regression on his total playmaking plays, "
      "on-ball scoring plays, transition scoring plays and half-court share of scoring.")
    a("- **Half-court PC** = padded points ÷ all playmaking plays (turnovers count as plays worth nothing) × half-court "
      "playmaking plays + turnover penalty × bad-pass turnovers − half-court playmaking plays × the value of a league "
      "half-court play (including its turnover penalty). **Transition PC** works the same way against the transition "
      "baseline, with PPPA scaled up by transition's efficiency over half court.")
    a("- So a passer gains by making many potential assists whose shots go in at a high rate. A missed shot costs him "
      "the value of an average play; a bad-pass turnover costs that plus the turnover penalty.")
    a("")
    a("**Columns:** PC = Playmaking rPC/75 (HC = half court, TR = transition). Plays = playmaking plays/75. "
      "Pot. AST, AST, Bad-pass TOV = per 75. PPPA and padded PPPA in points per play. % PM = share of his plays that "
      "are playmaking. Total rank = rank by Total rPC/75 among qualified players.")
    a("")

    for season in args.seasons:
        t, meta = season_table(season)
        a(f"## {season}")
        a("")
        a(f"{meta['n']} qualified players with a Playmaking PC ({meta['blank']} more have none because they have no "
          f"on-ball play-type rows). League average PPPA {meta['LG_AVG_PPPA']:.3f}; half-court baseline "
          f"{meta['HC_PPP_w_tov']:.3f} per play; transition PPPA multiplier {meta['TR_PPP_RATIO']:.3f}; share of "
          f"assisted points on one dribble or fewer {meta['PCT_AST_PTS_IN_PA']:.3f}.")
        a("")
        for title, part in ((f"Top {N}", t.nsmallest(N, "rank")), (f"Bottom {N}", t.nlargest(N, "rank").iloc[::-1])):
            a(f"### {title}")
            a("")
            a("| Rank | Player | Team | PC | HC | TR | Plays | Pot. AST | AST | Bad-pass TOV | PPPA | Padded PPPA | % PM | Total rank |")
            a("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
            for _, r in part.iterrows():
                a(f"| {r['rank']} | {r.Player} | {r.Tm} | {r.pc75:+.2f} | {r.hc75:+.2f} | {r.tr75:+.2f} | "
                  f"{r.plays75:.1f} | {r.pot75:.1f} | {r.ast75:.1f} | {r.tov75:.1f} | {r.pppa:.3f} | {r.padded:.3f} | "
                  f"{r.pct_pm:.0%} | {r.tot_rank} |")
            a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
