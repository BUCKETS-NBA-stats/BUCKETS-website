"""
scripts/analysis/playtype_baseline_audit.py

Step 1 of docs/2026-12-03_baseline_refinement_plan.md.

For every season, compares each playtype's league-average scoring PPP
(tab_avg_scoring_ppp, exactly as computed in build_season.phase1b_playtype)
with the half-court baseline LG_HC_PPP, and shows where today's
max(LG_HC_PPP, tab_avg) floor binds.

Also reports:
  - Putbacks average vs LG_HC_PPP (today's putback baseline) and LG_PUTBACK_PPP
  - Transition TR_AVG_PPP vs LG_HC_PPP
  - Each playtype's share of league scoring plays (volume trend, input to step 3)
  - The floor's effect in league points: (baseline - tab_avg) x scoring plays

Outputs:
  docs/playtype_baseline_audit_results.md

Analysis only. Does NOT modify build_season.py, config.py or calculation_spec.md.
"""

import io
import os
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "playtype_baseline_audit_results.md")

SEASONS = [
    "2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20",
    "2020-21", "2021-22", "2022-23", "2023-24", "2024-25", "2025-26",
]
IN_PROGRESS = {"2025-26"}

SLUG_NAME = {pt["slug"]: pt["name"] for pt in bs.PLAYTYPES}
SLUG_CAT  = {pt["slug"]: pt["category"] for pt in bs.PLAYTYPES}
ORDER = [pt["slug"] for pt in bs.PLAYTYPES]


def audit_season(season: str) -> tuple[list[dict], dict]:
    slug_dir = "regular"
    staging_path = os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__{slug_dir}.parquet")
    avg_path = os.path.join(REPO_ROOT, "assets", "data", "raw", season, slug_dir, "pbp_league_averages.json")
    if not os.path.exists(staging_path):
        raise FileNotFoundError(f"Missing staging file: {staging_path}. Run build_stage_season.py first.")
    if not os.path.exists(avg_path):
        raise FileNotFoundError(f"Missing league averages file: {avg_path}. Run scripts/ingest/nba_pbp_league_averages.py first.")

    df = pd.read_parquet(staging_path)
    cfg = build_config(avg_path)
    df = bs.compute_scoring_share_of_tov(df)
    hc = cfg["LG_HC_PPP"]

    # Approximate team games for per-team-game figures: 30 teams x max player GP.
    team_games = 30 * float(df["nba_trad__GP"].max())

    rows = []
    for slug in ORDER:
        p = bs.phase1a_playtype(df, slug)
        plays = float(p["scoring_plays"].sum())
        pts = float(p["pts"].sum())
        tab_avg = pts / plays
        if slug == "offrebound":
            current = hc                      # baseline_override in build_season.main
        else:
            current = max(hc, tab_avg)
        rows.append({
            "season": season,
            "slug": slug,
            "tab_avg": tab_avg,
            "hc": hc,
            "gap": tab_avg - hc,
            "current_baseline": current,
            "floor_binds": slug != "offrebound" and tab_avg < hc,
            "scoring_plays": plays,
            # League points removed from PAB by using `current` instead of tab_avg.
            # Positive = current baseline is stricter than the playtype's own average.
            "floor_effect_pts": (current - tab_avg) * plays,
            "floor_effect_per_team_game": (current - tab_avg) * plays / team_games,
        })

    pt2, tr_agg = bs.phase2_transition(df, cfg)
    tr_plays = float(pt2["scoring_plays"].sum())
    tr = {
        "season": season,
        "TR_AVG_PPP": tr_agg["TR_AVG_PPP"],
        "tr_pts_per_scoring_play": float(pt2["pts"].sum()) / tr_plays,
        "hc": hc,
        "lg_putback_ppp": cfg["LG_PUTBACK_PPP"],
        "TR_AVG_PLAYS": tr_agg["TR_AVG_PLAYS"],
        "tr_scoring_plays": tr_plays,
        "team_games": team_games,
    }
    return rows, tr


def fmt(x: float, nd: int = 3) -> str:
    return f"{x:.{nd}f}"


def main() -> int:
    all_rows, tr_rows = [], []
    for season in SEASONS:
        rows, tr = audit_season(season)
        all_rows.extend(rows)
        tr_rows.append(tr)
        binds = [SLUG_NAME[r["slug"]] for r in rows if r["floor_binds"]]
        print(f"[OK]   {season}: HC={tr['hc']:.3f}  floor binds for: {', '.join(binds) or 'none'}")

    a = pd.DataFrame(all_rows)
    t = pd.DataFrame(tr_rows)

    # Volume share of league scoring plays (non-transition playtypes + transition)
    tot = a.groupby("season")["scoring_plays"].sum() + t.set_index("season")["tr_scoring_plays"]
    a["share"] = a.apply(lambda r: r["scoring_plays"] / tot[r["season"]], axis=1)
    t["share"] = t.apply(lambda r: r["tr_scoring_plays"] / tot[r["season"]], axis=1)

    # Pooled (complete seasons only), weighted by scoring plays
    done = a[~a["season"].isin(IN_PROGRESS)]
    pooled = (
        done.assign(w_pts=done["tab_avg"] * done["scoring_plays"], w_hc=done["hc"] * done["scoring_plays"])
        .groupby("slug")
        .agg(plays=("scoring_plays", "sum"), w_pts=("w_pts", "sum"), w_hc=("w_hc", "sum"),
             seasons_binding=("floor_binds", "sum"), n=("floor_binds", "size"),
             fe=("floor_effect_per_team_game", "mean"))
    )
    pooled["avg"] = pooled["w_pts"] / pooled["plays"]
    pooled["hc"] = pooled["w_hc"] / pooled["plays"]

    lines = []
    L = lines.append
    L("# Play-type baseline audit — results")
    L("")
    L(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    L("**Script:** `scripts/analysis/playtype_baseline_audit.py`  ")
    L("**Plan step:** 1 of `docs/2026-12-03_baseline_refinement_plan.md`  ")
    L("**Seasons:** 2013-14 to 2025-26, regular season (2025-26 in progress; excluded from pooled figures)")
    L("")
    L("Play-type average = `tab_avg_scoring_ppp` = league points / league scoring plays for that play type, "
      "exactly as `phase1b_playtype` computes it. Half court = `LG_HC_PPP` for that season. "
      "Today's baseline is `max(LG_HC_PPP, play-type average)`, except Putbacks, which use `LG_HC_PPP`.")
    L("")
    L("**Floor effect** = (today's baseline − play-type average) × scoring plays, in points per team per game. "
      "It is how many points of PAB today's baseline takes away compared with judging the play type against its own average. "
      "Zero where the floor doesn't bind.")
    L("")

    L("## Pooled summary (2013-14 to 2024-25)")
    L("")
    L("| Play type | Category | Avg PPP | Half court | Gap | Seasons floor binds | Floor effect (pts/team/game) | Share of scoring plays (2024-25) |")
    L("|---|---|---|---|---|---|---|---|")
    last = a[a["season"] == "2024-25"].set_index("slug")
    for slug in ORDER:
        r = pooled.loc[slug]
        gap = r["avg"] - r["hc"]
        L(f"| {SLUG_NAME[slug]} | {SLUG_CAT[slug]} | {fmt(r['avg'])} | {fmt(r['hc'])} | {gap:+.3f} | "
          f"{int(r['seasons_binding'])} / {int(r['n'])} | {r['fe']:.2f} | {last.loc[slug, 'share']:.1%} |")
    tdone = t[~t["season"].isin(IN_PROGRESS)]
    w = tdone["tr_scoring_plays"]
    tr_avg = (tdone["TR_AVG_PPP"] * w).sum() / w.sum()
    tr_hc = (tdone["hc"] * w).sum() / w.sum()
    L(f"| Transition (TR_AVG_PPP, pts/poss) | transition | {fmt(tr_avg)} | {fmt(tr_hc)} | {tr_avg - tr_hc:+.3f} | n/a (step rule) | n/a | "
      f"{t.set_index('season').loc['2024-25', 'share']:.1%} |")
    L("")
    L("Putbacks: the 'seasons floor binds' column is not meaningful, because Putbacks use `LG_HC_PPP` directly. "
      "Their floor effect is negative: today's baseline is *more lenient* than the putback average.")
    L("")

    L("## Play-type average by season")
    L("")
    L("| Season | Half court | " + " | ".join(SLUG_NAME[s] for s in ORDER) + " | Transition |")
    L("|---|---|" + "---|" * (len(ORDER) + 1))
    for season in SEASONS:
        s = a[a["season"] == season].set_index("slug")
        tr = t.set_index("season").loc[season]
        cells = []
        for slug in ORDER:
            v = s.loc[slug, "tab_avg"]
            mark = " ▼" if s.loc[slug, "floor_binds"] else ""
            cells.append(f"{fmt(v)}{mark}")
        L(f"| {season}{' *' if season in IN_PROGRESS else ''} | {fmt(tr['hc'])} | " + " | ".join(cells) + f" | {fmt(tr['TR_AVG_PPP'])} |")
    L("")
    L("▼ = below half court, so today's floor raises the baseline to half court. * = season in progress.")
    L("")

    L("## Floor effect by season (points per team per game)")
    L("")
    L("| Season | " + " | ".join(SLUG_NAME[s] for s in ORDER) + " |")
    L("|---|" + "---|" * len(ORDER))
    for season in SEASONS:
        s = a[a["season"] == season].set_index("slug")
        L(f"| {season} | " + " | ".join(f"{s.loc[slug, 'floor_effect_per_team_game']:.2f}" for slug in ORDER) + " |")
    L("")

    L("## Share of league scoring plays by season")
    L("")
    L("| Season | " + " | ".join(SLUG_NAME[s] for s in ORDER) + " | Transition |")
    L("|---|" + "---|" * (len(ORDER) + 1))
    for season in SEASONS:
        s = a[a["season"] == season].set_index("slug")
        tr = t.set_index("season").loc[season]
        L(f"| {season} | " + " | ".join(f"{s.loc[slug, 'share']:.1%}" for slug in ORDER) + f" | {tr['share']:.1%} |")
    L("")

    L("## Transition and putback reference values by season")
    L("")
    L("| Season | Half court | TR_AVG_PPP (pts/poss) | Transition pts / scoring play | TR_AVG_PLAYS (per 100) | Putback avg (NBA.com) | League putback PPP |")
    L("|---|---|---|---|---|---|---|")
    for season in SEASONS:
        tr = t.set_index("season").loc[season]
        pb = a[(a["season"] == season) & (a["slug"] == "offrebound")].iloc[0]
        L(f"| {season} | {fmt(tr['hc'])} | {fmt(tr['TR_AVG_PPP'])} | {fmt(tr['tr_pts_per_scoring_play'])} | "
          f"{tr['TR_AVG_PLAYS']:.2f} | {fmt(pb['tab_avg'])} | {fmt(tr['lg_putback_ppp'])} |")
    L("")

    os.makedirs(os.path.dirname(RESULTS_DOC), exist_ok=True)
    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC.replace(chr(92), '/')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
