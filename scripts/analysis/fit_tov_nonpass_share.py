"""
scripts/analysis/fit_tov_nonpass_share.py

Fits, for each NBA.com play type, the share of its turnovers that are not bad passes.

NBA.com files a play by how the possession started for the player, not by what he did
with the ball, so a bad pass after catching a handoff counts as a handoff turnover.
PBPStats tells us how many of a player's turnovers were bad passes, but not in which
play types. Across players, those whose turnovers come mostly from one play type show
what that play type's turnovers are made of.

Data    = staging parquets, regular season, 2013-14 to 2025-26.
          T[t]    = round(TOV_POSS_PCT x POSS) for each of the 11 play types (as in build_season).
          nonpass = PBPStats turnovers - bad passes - bad passes out of bounds.
Players = 40+ PBPStats turnovers and at least one play-type turnover.
Target  = nonpass x SUM(T) / PBPStats turnovers. NBA.com play types hold about 97% of all
          turnovers; scaling each player's non-pass count to his play-type turnovers keeps
          the missing ones from pushing shares up.
Fit     = shares s[t] in [0, 1] minimising SUM over players of w x (target - SUM s[t] T[t])^2,
          w = 1 / sqrt(PBPStats turnovers).

Also reports:
  - one fit per season, and 2013-14..2018-19 vs 2019-20..2025-26
  - bootstrap standard errors (resampling player-seasons)
  - how well the shares predict each player's non-pass turnovers, against one
    league share for every play type

Output: docs/tov_nonpass_share_results.md

Analysis only. The pooled shares are copied by hand into config.py (NONPASS_TOV_SHARE).
"""

import io
import os
import sys
from datetime import datetime, timezone

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
from scipy.optimize import lsq_linear

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
STAGING_DIR = os.path.join(REPO_ROOT, "assets", "data", "staging")
OUT_PATH = os.path.join(REPO_ROOT, "docs", "tov_nonpass_share_results.md")

SLUGS = ["iso", "prballhandler", "postup", "misc", "prrollman", "handoff",
         "spotup", "offscreen", "cut", "offrebound", "transition"]
NAMES = {"iso": "ISO", "prballhandler": "PnR BH", "postup": "Post-Up", "misc": "Misc",
         "prrollman": "Roll/Pop", "handoff": "Handoff", "spotup": "Spot-Up",
         "offscreen": "Off-Screen", "cut": "Cut", "offrebound": "Putbacks",
         "transition": "Transition"}
SEASONS = [f"{y}-{(y + 1) % 100:02d}" for y in range(2013, 2026)]
MIN_TOV = 40
N_BOOT = 200


def load() -> pd.DataFrame:
    rows = []
    for s in SEASONS:
        path = os.path.join(STAGING_DIR, f"{s}__regular.parquet")
        st = pd.read_parquet(path)
        d = pd.DataFrame({t: (st[f"nba_pt_{t}__TOV_POSS_PCT"] * st[f"nba_pt_{t}__POSS"]).round()
                          for t in SLUGS}).fillna(0.0)
        bad = st["pbp__BadPassTurnovers"].fillna(0) + st["pbp__BadPassOutOfBoundsTurnovers"].fillna(0)
        d["tov"] = st["pbp__Turnovers"]
        d["nonpass"] = st["pbp__Turnovers"] - bad
        d["season"] = s
        d["Player"] = st["Player"]
        rows.append(d.dropna(subset=["tov"]))
    d = pd.concat(rows, ignore_index=True)
    d["pt_sum"] = d[SLUGS].sum(axis=1)
    d = d[(d["tov"] >= MIN_TOV) & (d["pt_sum"] > 0)].copy()
    d["target"] = d["nonpass"] * d["pt_sum"] / d["tov"]
    return d


def fit(d: pd.DataFrame) -> np.ndarray:
    w = 1.0 / np.sqrt(d["tov"].to_numpy())
    A = d[SLUGS].to_numpy() * w[:, None]
    b = d["target"].to_numpy() * w
    return lsq_linear(A, b, bounds=(0.0, 1.0)).x


def pred_error(d: pd.DataFrame, shares: np.ndarray) -> tuple[float, float]:
    """Weighted RMSE of predicted non-pass share of play-type turnovers: by play type vs one league share."""
    pt = d[SLUGS].to_numpy()
    actual = d["target"] / d["pt_sum"]
    by_type = (pt @ shares) / d["pt_sum"]
    uniform = d["target"].sum() / d["pt_sum"].sum()
    w = d["tov"]
    rmse = lambda e: float(np.sqrt((w * e ** 2).sum() / w.sum()))
    return rmse(actual - by_type), rmse(actual - uniform)


def main() -> None:
    d = load()
    pooled = fit(d)
    rng = np.random.default_rng(0)
    boot = np.array([fit(d.iloc[rng.integers(0, len(d), len(d))]) for _ in range(N_BOOT)])
    se = boot.std(axis=0)
    per_season = {s: fit(d[d["season"] == s]) for s in SEASONS}
    early = fit(d[d["season"] <= "2018-19"])
    late = fit(d[d["season"] >= "2019-20"])
    err_type, err_uni = pred_error(d, pooled)
    uniform = d["target"].sum() / d["pt_sum"].sum()

    print(f"[INFO] {len(d)} player-seasons, {SEASONS[0]} to {SEASONS[-1]}, {MIN_TOV}+ turnovers")
    for t, v, e in zip(SLUGS, pooled, se):
        print(f"  {NAMES[t]:11s} {v:.3f}  (SE {e:.3f})")
    print(f"[OK] RMSE of each player's non-pass share: by play type {err_type:.3f}, one league share {err_uni:.3f}")

    lines = [
        "# Non-pass share of turnovers by play type",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d')} by `scripts/analysis/fit_tov_nonpass_share.py`.",
        "",
        f"{len(d):,} player-seasons, {SEASONS[0]} to {SEASONS[-1]}, regular season, players with {MIN_TOV}+ turnovers.",
        "For each play type, the share of its NBA.com turnovers that are not bad passes, fitted so that",
        "each player's play-type turnovers times these shares add up as closely as possible to his",
        "non-pass turnovers from PBPStats (scaled to his play-type turnovers). Shares are kept between 0 and 1.",
        "",
        "## Pooled fit",
        "",
        "| Play type | Non-pass share | Bootstrap SE | 2013-14 to 2018-19 | 2019-20 to 2025-26 |",
        "|---|---|---|---|---|",
    ]
    for i, t in enumerate(SLUGS):
        lines.append(f"| {NAMES[t]} | {pooled[i]:.2f} | {se[i]:.3f} | {early[i]:.2f} | {late[i]:.2f} |")
    lines += [
        "",
        f"One league share for every play type: {uniform:.2f}.",
        "",
        "How well each set of shares predicts a player's non-pass share of his play-type turnovers",
        "(root mean square error, players counted by turnovers):",
        "",
        f"- By play type: {err_type:.3f}",
        f"- One league share: {err_uni:.3f}",
        "",
        "## By season",
        "",
        "| Season | n | " + " | ".join(NAMES[t] for t in SLUGS) + " |",
        "|---|---|" + "---|" * len(SLUGS),
    ]
    for s in SEASONS:
        n = int((d["season"] == s).sum())
        lines.append(f"| {s} | {n} | " + " | ".join(f"{v:.2f}" for v in per_season[s]) + " |")
    lines.append("")

    tmp = OUT_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    os.replace(tmp, OUT_PATH)
    print(f"[OK] Written: {OUT_PATH}")


if __name__ == "__main__":
    main()
