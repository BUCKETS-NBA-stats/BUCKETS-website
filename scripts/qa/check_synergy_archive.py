"""
Checks the Synergy archive tables (scripts/ingest/synergy_archive.py) against NBA.com, season by season.

  matching      share of Synergy's player-team rows matched to an NBA.com player
  play types    2013-14 on: Synergy's rows against NBA.com's for the same player, team and play type
  assists       Synergy's assists against NBA.com's box score, by player and team; half court +
                transition against all
  games         Synergy's games against NBA.com's, by player and team
  coverage      NBA.com players (by team) with minutes that Synergy doesn't list
  box score     Synergy's shots and points against the box score, by player and team
  preseason     whether preseason plays are mixed into players' totals (see check_season)

Writes reports/synergy_archive_checks.json and prints one line per season for each check.

Usage: .venv/Scripts/python -I scripts/qa/check_synergy_archive.py [--seasons 2013-14 ...]
"""
import argparse
import json
import os

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RAW_ROOT = os.path.join(REPO_ROOT, "assets", "data", "raw")
OUT = os.path.join(REPO_ROOT, "reports", "synergy_archive_checks.json")
NBA_PLAY_TYPES = ["Isolation", "PRBallHandler", "PRRollman", "Postup", "Spotup", "Handoff", "Cut",
                  "OffScreen", "OffRebound", "Misc", "Transition"]
KEY = ["PLAYER_ID", "TEAM_ID"]


def raw(season: str, name: str) -> pd.DataFrame | None:
    p = os.path.join(RAW_ROOT, season, "regular", name)
    return pd.read_parquet(p) if os.path.exists(p) else None


def q(s: pd.Series, p: float) -> float:
    return round(float(np.nanquantile(s, p)), 3) if len(s) else float("nan")


def check_season(season: str) -> dict:
    plays = raw(season, "synergy_playtypes.parquet")
    ast = raw(season, "synergy_assists.parquet")
    roster = raw(season, "nba_player_team_names.parquet")
    out: dict = {}

    # Matching
    rows = pd.concat([plays[["SYNERGY_NAME", "TEAM_ID", "MATCH", "POSS"]], ast[["SYNERGY_NAME", "TEAM_ID", "MATCH", "POSS"]]])
    pairs = rows.groupby(["SYNERGY_NAME", "TEAM_ID"]).agg(MATCH=("MATCH", "first"), POSS=("POSS", "max"))
    out["matching"] = {"rows": int(len(pairs)), "matched_pct": round(100 * (pairs.MATCH != "unmatched").mean(), 2),
                       "unmatched_rows": int((pairs.MATCH == "unmatched").sum()),
                       "unmatched_plays": int(pairs.loc[pairs.MATCH == "unmatched", "POSS"].sum())}
    plays = plays[plays.PLAYER_ID.notna()].copy()
    ast = ast[ast.PLAYER_ID.notna()].copy()
    plays["PLAYER_ID"] = plays.PLAYER_ID.astype("int64")
    ast["PLAYER_ID"] = ast.PLAYER_ID.astype("int64")

    # Duplicate rows (two Synergy names landing on one player-team-play type)
    dup = plays.duplicated(KEY + ["PLAY_TYPE"], keep=False)
    out["duplicate_rows"] = int(dup.sum())

    # Play types against NBA.com
    nba = raw(season, "nba_playtypes.parquet")
    if nba is not None:
        n = nba[nba.PLAY_TYPE.isin(NBA_PLAY_TYPES)].groupby(KEY + ["PLAY_TYPE"], as_index=False)[["POSS", "PTS", "FGA", "FGM"]].sum()
        s = plays[plays.PLAY_TYPE.isin(NBA_PLAY_TYPES)].groupby(KEY + ["PLAY_TYPE"], as_index=False)[["POSS", "PTS", "FGA", "FGM"]].sum()
        j = n.merge(s, on=KEY + ["PLAY_TYPE"], how="outer", suffixes=("_nba", "_syn"), indicator=True)
        both = j[j._merge == "both"]
        syn_only = j[j._merge == "right_only"]
        nba_only = j[j._merge == "left_only"]
        out["play_types"] = {
            "nba_rows": int(len(n)), "syn_rows": int(len(s)),
            "nba_rows_in_syn_pct": round(100 * len(both) / len(n), 2),
            "nba_only_rows": int(len(nba_only)), "nba_only_plays": int(nba_only.POSS_nba.sum()),
            "syn_only_rows": int(len(syn_only)), "syn_only_plays": int(syn_only.POSS_syn.sum()),
            "syn_only_rows_10plus": int((syn_only.POSS_syn >= 10).sum()),
            "plays_ratio_syn_to_nba": round(both.POSS_syn.sum() / both.POSS_nba.sum(), 4),
            "points_ratio": round(both.PTS_syn.sum() / both.PTS_nba.sum(), 4),
            "fga_ratio": round(both.FGA_syn.sum() / both.FGA_nba.sum(), 4),
            "plays_corr": round(float(both[["POSS_syn", "POSS_nba"]].corr().iloc[0, 1]), 4),
            "rows_exact_plays_pct": round(100 * (both.POSS_syn == both.POSS_nba).mean(), 1),
            "rows_within_2_plays_pct": round(100 * ((both.POSS_syn - both.POSS_nba).abs() <= 2).mean(), 1),
            "by_play_type_plays_ratio": {pt: round(g.POSS_syn.sum() / g.POSS_nba.sum(), 3)
                                         for pt, g in both.groupby("PLAY_TYPE")},
        }

    # Assists against the box score
    a_all = ast[ast.SPLIT == "All"].groupby(KEY)["AST"].sum()
    a_hc = ast[ast.SPLIT == "HalfCourt"].groupby(KEY)["AST"].sum()
    a_tr = ast[ast.SPLIT == "Transition"].groupby(KEY)["AST"].sum()
    box = roster.groupby(KEY)["AST"].sum()
    j = pd.DataFrame({"syn": a_all, "box": box}).dropna()
    big = j[j.box >= 50]
    ratio = big.syn / big.box
    split = pd.DataFrame({"all": a_all, "hc": a_hc, "tr": a_tr}).fillna(0)
    split = split[split["all"] > 0]
    out["assists"] = {
        "syn_total": int(a_all.sum()), "box_total": int(box.sum()),
        "total_ratio": round(a_all.sum() / box.sum(), 4),
        "matched_rows_ratio": round(j.syn.sum() / j.box.sum(), 4),
        "players_50plus": int(len(big)),
        "ratio_p10_median_p90": [q(ratio, .1), q(ratio, .5), q(ratio, .9)],
        "exact_pct": round(100 * (big.syn == big.box).mean(), 1),
        "hc_plus_tr_over_all": round((split.hc + split.tr).sum() / split["all"].sum(), 4),
        "hc_plus_tr_equal_pct": round(100 * ((split.hc + split.tr) == split["all"]).mean(), 1),
        "transition_share_pct": round(100 * split.tr.sum() / split["all"].sum(), 1),
    }

    # Shots and points: the 11 play types summed against the box score (every season)
    sp = plays[plays.PLAY_TYPE.isin(NBA_PLAY_TYPES)].groupby(KEY)[["FGA", "PTS"]].sum()
    bx = roster.groupby(KEY)[["FGA", "PTS"]].sum()
    j = sp.join(bx, lsuffix="_syn", rsuffix="_box", how="outer").fillna(0)
    syn_no_box = j[(j.FGA_box == 0) & (j.FGA_syn > 0)]
    out["box_score"] = {
        "fga_ratio": round(j.FGA_syn.sum() / j.FGA_box.sum(), 4),
        "pts_ratio": round(j.PTS_syn.sum() / j.PTS_box.sum(), 4),
        "rows_fga_exact_pct": round(100 * (j.FGA_syn == j.FGA_box)[j.FGA_box > 0].mean(), 1),
        "rows_syn_fga_over_box_by_5plus": int((j.FGA_syn - j.FGA_box >= 5).sum()),
        "syn_fga_with_no_box_row": int(syn_no_box.FGA_syn.sum()),
        "unmatched_fga": int(raw(season, "synergy_playtypes.parquet").query("MATCH == 'unmatched'")
                             .loc[lambda d: d.PLAY_TYPE.isin(NBA_PLAY_TYPES), "FGA"].sum()),
    }

    # Preseason: fit each player's Synergy shots as (a x his regular-season shots) + (b x his preseason
    # shots), weights at least zero. a is the share of the regular season Synergy logged; b is the share
    # of his preseason mixed in (0 = none; 0.125 would be about one preseason game of eight).
    pre = raw(season, "nba_preseason_player_team.parquet")
    if pre is not None:
        from scipy.optimize import nnls
        j = (plays[plays.PLAY_TYPE.isin(NBA_PLAY_TYPES)].groupby(KEY)["FGA"].sum().rename("syn").to_frame()
             .join(roster.groupby(KEY)["FGA"].sum().rename("reg"), how="outer")
             .join(pre.groupby(KEY)["FGA"].sum().rename("pre"), how="outer").fillna(0))
        X, y = j[["reg", "pre"]].to_numpy(float), j["syn"].to_numpy(float)
        w = nnls(X, y)[0]
        rng = np.random.default_rng(0)
        boot = [nnls(X[i], y[i])[0][1] for i in (rng.integers(0, len(y), len(y)) for _ in range(200))]
        out["preseason"] = {"regular_weight": round(float(w[0]), 4), "preseason_weight": round(float(w[1]), 4),
                            "preseason_weight_p95": round(float(np.quantile(boot, 0.95)), 4)}
        if j["syn"].sum() < 0.95 * j["reg"].sum():
            # A partial season (2023-24 runs to March 20, 2024) against full-season shots: players' preseason
            # shots stand in for their early-season role, so the weight isn't about preseason. Against
            # shots through March 20, 2023-24's preseason weight is 0.005 (checked December 2026).
            out["preseason"]["note"] = "partial season: compared with the full season, so not a test of preseason"

    # Games
    g_syn = pd.concat([plays[KEY + ["GP"]], ast[KEY + ["GP"]]]).groupby(KEY)["GP"].max()
    g = pd.DataFrame({"syn": g_syn, "nba": roster.groupby(KEY)["GP"].sum()}).dropna()
    out["games"] = {"rows": int(len(g)), "exact_pct": round(100 * (g.syn == g.nba).mean(), 1),
                    "syn_over_nba_total": round(g.syn.sum() / g.nba.sum(), 4),
                    "rows_more_than_nba": int((g.syn > g.nba).sum())}

    # NBA.com players Synergy doesn't list
    listed = set(map(tuple, pd.concat([plays[KEY], ast[KEY]]).drop_duplicates().to_numpy()))
    r = roster[roster.MIN > 0]
    miss = r[[tuple(k) not in listed for k in r[KEY].to_numpy()]]
    out["coverage"] = {"nba_rows_with_minutes": int(len(r)), "missing_rows": int(len(miss)),
                       "missing_minutes": int(miss.MIN.sum()), "missing_minutes_pct": round(100 * miss.MIN.sum() / r.MIN.sum(), 3),
                       "missing_biggest": miss.nlargest(5, "MIN")[["PLAYER_NAME", "TEAM_ABBREVIATION", "GP", "MIN"]].to_dict("records")}
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seasons", nargs="*")
    args = ap.parse_args()
    seasons = args.seasons or sorted(s for s in os.listdir(RAW_ROOT)
                                     if os.path.exists(os.path.join(RAW_ROOT, s, "regular", "synergy_playtypes.parquet")))
    res = {s: check_season(s) for s in seasons}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(res, f, indent=1, ensure_ascii=False, default=str)

    print("season   matched  dup | play types: nba in syn, syn-only rows (10+), plays ratio, pts ratio, corr, exact, within 2 "
          "| assists: total ratio, p10/med/p90, exact, hc+tr=all | games exact | missing min % "
          "| box: FGA ratio, PTS ratio, rows exact FGA, unmatched FGA | preseason weight (95th pct)")
    for s, r in res.items():
        m, p, a, g, c, b = r["matching"], r.get("play_types"), r["assists"], r["games"], r["coverage"], r["box_score"]
        pt = (f"{p['nba_rows_in_syn_pct']:5.1f}% {p['syn_only_rows']:4d} ({p['syn_only_rows_10plus']:3d}) "
              f"{p['plays_ratio_syn_to_nba']:.3f} {p['points_ratio']:.3f} {p['plays_corr']:.3f} "
              f"{p['rows_exact_plays_pct']:5.1f}% {p['rows_within_2_plays_pct']:5.1f}%") if p else " " * 50
        print(f"{s}  {m['matched_pct']:6.2f}% {r['duplicate_rows']:3d} | {pt} | {a['total_ratio']:.3f} "
              f"{a['ratio_p10_median_p90']} {a['exact_pct']:5.1f}% {a['hc_plus_tr_equal_pct']:5.1f}% | "
              f"{g['exact_pct']:5.1f}% | {c['missing_minutes_pct']:.3f} | {b['fga_ratio']:.4f} {b['pts_ratio']:.4f} "
              f"{b['rows_fga_exact_pct']:5.1f}% {b['unmatched_fga']} | "
              + ("partial season, not tested" if "note" in r.get("preseason", {}) else
                 f"{r['preseason']['preseason_weight']:.3f} ({r['preseason']['preseason_weight_p95']:.3f})"
                 if "preseason" in r else "n/a"))
    print(f"[OK] Wrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
