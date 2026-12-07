"""
scripts/analysis/xfg_playmaking_compare.py

Playmaking rPC/75 leaders and laggards under two ways of padding PPPA, side by side, for seasons
with NBA.com per-shot xFG:

  - League average: actual PPPA padded with 400 plays at the league average (the pipeline today).
  - Shot quality:   actual PPPA padded with 600 plays at the passer's own shot-quality estimate
                    (the pipeline from XFG_FIRST_SEASON on).

Both columns come from a full build_season.py run written to a scratch file; the league-average
run forces Phase 3a's league-average padding, so everything downstream follows the pipeline.

Inputs: scripts/analysis/credit_curve_cache/xfg/{season}/ (from scripts/analysis/xfg_fetch.py)
Output: docs/xfg_playmaking_compare.md
Analysis only. Does NOT modify build_season.py.
"""

import argparse
import contextlib
import io
import os
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
import scripts.analysis.xfg_prior_test as xp

SCRATCH = os.path.join(REPO_ROOT, "scripts", "analysis", "credit_curve_cache", "xfg_compare")
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "xfg_playmaking_compare.md")
K_LEAGUE = 400
K_XFG = 600
POSS_MIN = 600
N = 25
PC = "Playmaking rPC/75"


def run_build(season: str, out_path: str, league_average: bool) -> pd.DataFrame:
    """Run build_season.main into out_path. league_average=True forces the league-average padding
    (PADDING_VOLUME plays at LG_AVG_PPPA); otherwise the pipeline pads toward shot quality."""
    orig = bs.phase3a_passing

    def league_only(*a, **kw):
        kw["shot_quality"] = None
        return orig(*a, **kw)

    if league_average:
        bs.phase3a_passing = league_only
    argv = sys.argv
    sys.argv = ["build_season.py", "--season", season, "--season-type", "Regular Season", "--output", out_path]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            bs.main()
    finally:
        sys.argv = argv
        bs.phase3a_passing = orig
    return pd.read_csv(out_path)


def side_by_side(a: pd.DataFrame, b: pd.DataFrame, top: bool) -> list[str]:
    ra = a.sort_values(PC, ascending=not top).head(N)
    rb = b.sort_values(PC, ascending=not top).head(N)
    rank_a = a[PC].rank(ascending=False, method="min").astype(int)
    rank_b = b[PC].rank(ascending=False, method="min").astype(int)
    out = ["| | League average, 400 plays | rPC/75 | Rank with shot quality | | Shot quality, 600 plays | rPC/75 | "
           "Rank with league average |",
           "|---|---|---|---|---|---|---|---|"]
    for (ia, x), (ib, y) in zip(ra.iterrows(), rb.iterrows()):
        out.append(f"| {rank_a[ia]} | {ia} | {x[PC]:+.2f} | {rank_b[ia]} | {rank_b[ib]} | {ib} | "
                   f"{y[PC]:+.2f} | {rank_a[ib]} |")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Playmaking rPC/75 lists: league-average vs shot-quality padding.")
    ap.add_argument("--seasons", nargs="+", default=["2025-26", "2026-27"])
    args = ap.parse_args()
    os.makedirs(SCRATCH, exist_ok=True)

    L = []
    a = L.append
    a("# Playmaking leaders and laggards: league-average vs shot-quality padding")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/xfg_playmaking_compare.py`  ")
    a(f"**Data:** regular season, players with Poss ≥ {POSS_MIN}. Playmaking PC per 75 of the player's possessions.")
    a("")
    a("Two ways of padding PPPA (playmaking points per playmaking play, turnovers excluded) before it goes into "
      "Playmaking PC. Everything else is the same full pipeline calculation.")
    a("")
    a(f"- **League average, {K_LEAGUE} plays:** actual PPPA averaged with {K_LEAGUE} plays at the league average.")
    a(f"- **Shot quality, {K_XFG} plays:** actual PPPA averaged with {K_XFG} plays at the passer's own shot-quality "
      "estimate: points on his assisted makes ÷ the sum of 1/xFG over those makes (NBA.com xFG; settings in "
      "`docs/calculation_spec.md`, Phase 3). This estimates the quality of every shot his passes led to, misses "
      "included. This is what the pipeline uses from 2025-26 on.")
    a("")
    a("In each table, the left half ranks by the league-average method and the right half by the shot-quality "
      "method. The rank columns beside each player show where the other method puts him.")
    a("")

    for season in args.seasons:
        n_games = xp.load_cache(season)[0]["game_id"].nunique()
        yy = season.split("-")[1]
        base = run_build(season, os.path.join(SCRATCH, f"league-table-20{yy}-league.csv"), True)
        alt = run_build(season, os.path.join(SCRATCH, f"league-table-20{yy}-xfg.csv"), False)
        shipped = pd.read_csv(os.path.join(REPO_ROOT, "assets", "data", "season", f"league-table-20{yy}.csv"))
        same = (alt.set_index("Player")[PC] - shipped.set_index("Player")[PC]).abs().max()
        print(f"[INFO] {season}: shot-quality run vs shipped CSV, max |diff| {same:.6f}")

        keep = base["Possessions"] >= POSS_MIN
        A = base[keep & base[PC].notna()].set_index("Player")
        B = alt.set_index("Player").loc[A.index]
        d = B[PC] - A[PC]
        a(f"## {season}")
        a("")
        a(f"{len(A)} players with Poss ≥ {POSS_MIN}. xFG from {n_games} games. Change from league-average to "
          f"shot-quality padding: typical {d.abs().mean():.2f} rPC/75, largest {d.abs().max():.2f}; "
          f"{int((A[PC].rank(ascending=False) - B[PC].rank(ascending=False)).abs().gt(25).sum())} players move "
          "more than 25 places.")
        a("")
        a(f"### Top {N}")
        a("")
        L.extend(side_by_side(A, B, top=True))
        a("")
        a(f"### Bottom {N}")
        a("")
        L.extend(side_by_side(A, B, top=False))
        a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + "\n")
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
