"""
scripts/diagnostics/playmaking_trace.py

Traces the full HC + Transition playmaking calculation for one player.

Usage:
    .venv/Scripts/python.exe scripts/diagnostics/playmaking_trace.py \\
        --season 2024-25 --player "Nikola Jokic"

    # Partial / case-insensitive match:
    .venv/Scripts/python.exe scripts/diagnostics/playmaking_trace.py \\
        --season 2024-25 --player jokic

    # Top-10 compact comparison table:
    .venv/Scripts/python.exe scripts/diagnostics/playmaking_trace.py \\
        --season 2024-25 --top 10

Read-only — does not modify any pipeline code or data.
"""

import argparse
import json
import os
import sys
import io
import unicodedata

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import numpy as np

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

OB_SLUGS = ["iso", "prballhandler", "postup", "misc"]
OB_NAMES = {"iso": "ISO", "prballhandler": "PNRBH", "postup": "Post-Up", "misc": "Misc"}


# ── Formatting helpers ────────────────────────────────────────────────────────

def _f(v, decimals=4):
    """Format a scalar value for display."""
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "—"
    return f"{v:,.{decimals}f}"


def _row(label, value, decimals=4, indent=0):
    pad = "  " * indent
    print(f"  {pad}{label:<52}  {_f(value, decimals)}")


def _section(title):
    print()
    print(f"  {'─' * 70}")
    print(f"  {title}")
    print(f"  {'─' * 70}")


def _header(title):
    w = 76
    print("=" * w)
    print(f"  {title}")
    print("=" * w)


# ── Pipeline runner (only the phases we need) ─────────────────────────────────

def _run_pipeline(season: str):
    """
    Load staging data and run Phases 1a, 2, 3a, 1b, 3b, 4, 5 for all players.
    Returns a dict of all intermediate DataFrames and aggregates.
    Suppresses per-phase [OK] / [WARN] prints during load.
    """
    season_type_slug = "regular"

    staging_path = os.path.join(REPO_ROOT, "assets", "data", "staging",
                                f"{season}__{season_type_slug}.parquet")
    avg_path     = os.path.join(REPO_ROOT, "assets", "data", "raw",
                                season, season_type_slug, "pbp_league_averages.json")
    pct_ast_path = os.path.join(REPO_ROOT, "assets", "data", "raw",
                                season, season_type_slug, "pct_ast_pts_in_pa.json")

    if not os.path.exists(staging_path):
        sys.exit(f"ERROR: Missing staging file: {staging_path}")
    if not os.path.exists(avg_path):
        sys.exit(f"ERROR: Missing league averages file: {avg_path}")
    if not os.path.exists(pct_ast_path):
        sys.exit(f"ERROR: Missing PCT_AST file: {pct_ast_path}")

    df = pd.read_parquet(staging_path)
    cfg = build_config(avg_path)
    with open(pct_ast_path, encoding="utf-8") as f:
        bs.passing_config(cfg, season, json.load(f)["values"]["PCT_AST_PTS_IN_PA"], df)

    # Suppress [WARN] from ScoringShareOfTOV — expected for players without play-by-play counts
    import io as _io
    _null = _io.StringIO()
    _orig_stdout = sys.stdout
    sys.stdout = _null
    df = bs.compute_scoring_share_of_tov(df)
    sys.stdout = _orig_stdout

    # Phase 1a
    pt1a = {pt["slug"]: bs.phase1a_playtype(df, pt["slug"]) for pt in bs.PLAYTYPES}

    # Phase 2
    pt2, tr_agg = bs.phase2_transition(df, cfg)

    # Phase 3a
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg)

    # Phase 1b  (needs lg_avg_onball_tov_rate from 3a)
    pt1b = {}
    for pt in bs.PLAYTYPES:
        baseline = cfg["LG_HC_PPP"] if pt["slug"] == "offrebound" else None
        pt1b[pt["slug"]] = bs.phase1b_playtype(
            pt1a[pt["slug"]], agg3a["lg_avg_onball_tov_rate"], cfg, baseline
        )

    # Phase 3b
    pt3b = bs.phase3b_passing(pt3a, agg3a, tr_agg["TR_PPP_RATIO"], cfg)

    # Phase 4
    pt4 = bs.phase4_transition(pt2, pt3b, tr_agg, cfg)

    # Phase 5
    pt5 = bs.phase5_floor_raising(pt1b, pt3b, df, cfg)

    return dict(
        df=df, cfg=cfg, pt1a=pt1a, pt1b=pt1b,
        pt2=pt2, tr_agg=tr_agg,
        pt3a=pt3a, pt3b=pt3b, agg3a=agg3a,
        pt4=pt4, pt5=pt5,
    )


# ── Player lookup ─────────────────────────────────────────────────────────────

def _ascii_fold(s: str) -> str:
    """Normalize diacritics to ASCII for fuzzy matching (e.g. 'Jokić' → 'jokic')."""
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii").lower()


def _find_player(df: pd.DataFrame, query: str):
    """
    Return the PLAYER_ID and canonical name for a case-insensitive partial match.
    Supports ASCII-folded queries so 'jokic' matches 'Nikola Jokić'.
    Exits with a helpful message if 0 or 2+ matches.
    """
    q = _ascii_fold(query)
    unique = (
        df[["PLAYER_ID", "Player"]]
        .dropna(subset=["PLAYER_ID", "Player"])
        .drop_duplicates(subset=["PLAYER_ID"])
    )
    matches = unique[unique["Player"].apply(_ascii_fold).str.contains(q, regex=False)]
    if matches.empty:
        sys.exit(f"ERROR: No player found matching '{query}'")
    if len(matches) > 1:
        names = ", ".join(matches["Player"].tolist())
        sys.exit(f"ERROR: '{query}' matches {len(matches)} players: {names}\nBe more specific.")
    row = matches.iloc[0]
    return int(row["PLAYER_ID"]), row["Player"]


# ── Raw staging inputs for one player ────────────────────────────────────────

def _player_raw(df: pd.DataFrame, pid: int):
    """Extract raw staging columns for a single player."""
    row = df[df["PLAYER_ID"] == pid]
    if row.empty:
        return {}
    r = row.iloc[0]

    def g(col):
        v = r.get(col, np.nan)
        return float(v) if pd.notna(v) else np.nan

    return {
        "gp":           g("nba_trad__GP"),
        "poss":         g("pbp__OffPoss"),
        "ast":          g("nba_pass__AST"),
        "secondary":    g("nba_pass__SECONDARY_AST"),
        "ast_adj":      g("nba_pass__AST_ADJ"),
        "pot_ast":      g("nba_pass__POTENTIAL_AST"),
        "ast_pts":      g("nba_pass__AST_PTS_CREATED"),
        "bad_pass":     g("pbp__BadPassTurnovers"),
        "bad_oob":      g("pbp__BadPassOutOfBoundsTurnovers"),
        "tr_poss":      g("nba_pt_transition__POSS"),
        "tr_tov_pct":   g("nba_pt_transition__TOV_POSS_PCT"),
    }


def _pt1a_player(pt1a: dict, pid: int):
    """Extract per-slug Phase 1a results for a single player."""
    out = {}
    for slug in OB_SLUGS:
        df = pt1a.get(slug, pd.DataFrame())
        if df.empty or "PLAYER_ID" not in df.columns:
            out[slug] = {}
            continue
        row = df[df["PLAYER_ID"] == pid]
        if row.empty:
            out[slug] = {}
        else:
            r = row.iloc[0]
            out[slug] = {k: float(r[k]) if pd.notna(r[k]) else 0.0
                         for k in ["tov_total", "scoring_tovs", "scoring_plays"]
                         if k in r}
    # Transition
    tr = pt1a.get("transition")
    if tr is not None and not tr.empty:
        row = tr[tr["PLAYER_ID"] == pid] if "PLAYER_ID" in tr.columns else pd.DataFrame()
        if not row.empty:
            r = row.iloc[0]
            out["transition"] = {k: float(r[k]) if pd.notna(r[k]) else 0.0
                                 for k in ["tov_total", "scoring_tovs", "scoring_plays"]
                                 if k in r}
    return out


def _get(df: pd.DataFrame, pid: int, col: str):
    """Safely get a single cell from a DataFrame by PLAYER_ID."""
    if "PLAYER_ID" not in df.columns:
        return np.nan
    row = df[df["PLAYER_ID"] == pid]
    if row.empty or col not in df.columns:
        return np.nan
    v = row.iloc[0][col]
    return float(v) if pd.notna(v) else np.nan


# ── Full trace for one player ─────────────────────────────────────────────────

def print_trace(season: str, player_name: str, pid: int, pipe: dict):
    cfg    = pipe["cfg"]
    df     = pipe["df"]
    pt3a   = pipe["pt3a"]
    pt3b   = pipe["pt3b"]
    agg3a  = pipe["agg3a"]
    tr_agg = pipe["tr_agg"]
    pt4    = pipe["pt4"]

    raw = _player_raw(df, pid)

    def g3a(col): return _get(pt3a, pid, col)
    def g3b(col): return _get(pt3b, pid, col)
    def g4(col):  return _get(pt4,  pid, col)

    gp   = raw.get("gp", np.nan)
    tov_pen = cfg["TOV_PENALTY"]

    _header(f"Playmaking Trace: {player_name}  ({season} Regular Season)")

    # ── INPUTS ────────────────────────────────────────────────────────────────
    _section("INPUTS (from raw data / staging)")
    _row("GP",                  gp, 0)
    _row("Possessions",         raw.get("poss"), 0)
    print()
    _row("AST",                 raw.get("ast"), 0)
    _row("Secondary AST",       raw.get("secondary"), 0)
    _row("AST Adj",             raw.get("ast_adj"), 0)
    _row("Potential AST",       raw.get("pot_ast"), 0)
    _row("AST PTS Created",     raw.get("ast_pts"), 1)
    print()
    _row("BadPass TOVs",        raw.get("bad_pass"), 0)
    _row("BadPass OOB TOVs",    raw.get("bad_oob"), 0)

    # ── PLAYMAKING VOLUME ─────────────────────────────────────────────────────
    _section("INTERMEDIATE — PLAYMAKING VOLUME")
    ft_assist    = g3a("ft_assist")
    pm_ex_tov    = g3a("playmaking_plays_ex_tov")
    pm_tovs      = g3a("playmaking_tovs")
    tot_pm_plays = g3a("total_playmaking_plays")
    est_hc_fin   = g3b("est_hc_pm_plays_final")
    est_tr_fin   = g3b("est_tr_pm_plays_final")

    _row(f"FT Assists  (= AST_Adj − AST − Secondary)",                ft_assist, 2)
    _row("Playmaking Plays ex TOV  (= PotAST, + FT assists from 2024-25)", pm_ex_tov, 2)
    _row("Playmaking TOVs  (= BadPass + BadPassOOB)",                  pm_tovs, 2)
    _row("Total Playmaking Plays  (= ex_TOV + TOVs)",                  tot_pm_plays, 2)
    print()
    _row("Est HC PM Plays  (final, normalized)",                       est_hc_fin, 2)
    _row("Est TR PM Plays  (final, normalized)",                       est_tr_fin, 2)

    # ── POINTS & PPPA ─────────────────────────────────────────────────────────
    _section("INTERMEDIATE — POINTS & PPPA")
    pct        = cfg["PCT_AST_PTS_IN_PA"]
    pp_ft      = cfg["PTS_PER_FT_TRIP"]
    K          = cfg["PADDING_VOLUME"]
    pm_pts     = g3a("playmaking_pts")
    act_pppa   = g3a("actual_pppa")
    padded     = g3a("pppa_padded")
    lg_pppa    = agg3a["LG_AVG_PPPA"]
    tr_ppp_ratio = tr_agg["TR_PPP_RATIO"]
    est_hc_pppa  = g3b("est_actual_hc_pppa")
    est_tr_pppa  = g3b("est_actual_tr_pppa")
    est_hc_pts   = g3b("est_hc_pm_pts")
    est_tr_pts   = g3b("est_tr_pm_pts")
    hc_pad_pppa  = g3b("hc_padded_pppa")
    tr_pad_pppa  = g3b("tr_padded_pppa")

    _row(f"PCT_AST_PTS_IN_PA  (season constant)",                      pct, 4)
    _row(f"Playmaking Pts  (= made-shot AST_PTS×share + FT×{pp_ft:.3f})", pm_pts, 4)
    print()
    _row("LG_AVG_PPPA  (season constant)",                             lg_pppa, 4)
    _row("Actual PPPA  (= Pts / Plays_ex_TOV)",                        act_pppa, 4)
    _row(f"Padded PPPA  (= (LG×{K} + Pts) / (Plays + {K}))",          padded, 4)
    print()
    _row("TR_PPP_RATIO  (season constant)",                            tr_ppp_ratio, 4)
    _row("Est Actual HC PPPA",                                         est_hc_pppa, 4)
    _row("Est Actual TR PPPA  (= HC × TR_RATIO)",                      est_tr_pppa, 4)
    print()
    _row("Est HC Playmaking Points",                                   est_hc_pts, 4)
    _row("Est TR Playmaking Points",                                   est_tr_pts, 4)
    print()
    _row("HC Padded PPPA",                                             hc_pad_pppa, 4)
    _row("TR Padded PPPA  (= HC_pad × TR_RATIO)",                      tr_pad_pppa, 4)

    # ── HC PLAYMAKING PAB ─────────────────────────────────────────────────────
    _section("INTERMEDIATE — HC PLAYMAKING PAB")
    hc_pm_tovs   = g3a("hc_playmaking_tovs")
    lg_tov_rate  = agg3a["lg_avg_onball_tov_rate"]
    hc_ppp_w_tov = agg3a["HC_PPP_w_tov_penalty"]
    xtov_hc      = g3b("xtov")
    hc_pab       = g3b("hc_playmaking_pab")

    def _safe(v): return v if not (isinstance(v, float) and np.isnan(v)) else None
    def _nan(*vals): return any(isinstance(v, float) and np.isnan(v) for v in vals)

    hc_tov_rate = (hc_pm_tovs / est_hc_fin
                   if not _nan(hc_pm_tovs, est_hc_fin) and est_hc_fin > 0 else np.nan)

    _row("HC Playmaking TOVs  (total − TR)",                           hc_pm_tovs, 2)
    _row("HC Playmaking TOV rate  (= HC TOVs / Est HC PM Plays)",      hc_tov_rate, 4)
    print()
    _row("Lg Avg On-ball TOV rate  (season constant)",                 lg_tov_rate, 4)
    print()
    _row("HC PPP w/ TOV penalty  (season constant)",                   hc_ppp_w_tov, 4)
    _row("xTOV  (= est_HC_final × lg_tov_rate)",                       xtov_hc, 4)
    if not _nan(hc_pad_pppa, est_hc_fin, hc_pm_tovs, hc_ppp_w_tov):
        rev  = hc_pad_pppa * (est_hc_fin - hc_pm_tovs)
        cost = hc_pm_tovs * tov_pen
        base = -est_hc_fin * hc_ppp_w_tov
        _row("  Padded HC playmaking points  (padded_PPPA × Est HC PM Plays)", rev, 4)
        _row("  TOV penalty  (HC TOVs × TOV_penalty)",                  cost, 4)
        _row("  Baseline  (−Est HC PM Plays × HC_PPP_w_tov)",           base, 4)
    _row("HC Playmaking PAB  (total)",                                 hc_pab, 4)
    hc_pab_g = hc_pab / gp if not _nan(hc_pab, gp) and gp > 0 else np.nan
    _row("HC Playmaking PAB / G",                                      hc_pab_g, 4)

    # ── TRANSITION PLAYMAKING PAB ─────────────────────────────────────────────
    _section("INTERMEDIATE — TRANSITION PLAYMAKING PAB")
    tr_pm_tovs        = g4("playmaking_tovs")
    tr_pm_plays       = g4("playmaking_plays")        # = est_tr_pm_plays_final
    tr_pm_pts         = g4("playmaking_pts")          # = est_tr_pm_pts (actual, not padded)
    xtov_tr           = g4("xtov")                    # = TR poss × TR_OVERALL_TOV_RATE
    baseline_ppp      = g4("baseline_ppp")            # volume-dependent blended PPP
    prf_base_w_xtov   = g4("playmaking_prf_baseline_w_xtov")
    tr_pab            = g4("playmaking_points_created")
    tr_overall_tov    = tr_agg["TR_OVERALL_TOV_RATE"]

    tr_tov_rate = (tr_pm_tovs / tr_pm_plays
                   if not _nan(tr_pm_tovs, tr_pm_plays) and tr_pm_plays > 0 else np.nan)

    _row("TR Playmaking TOVs",                                         tr_pm_tovs, 2)
    _row("TR Playmaking TOV rate  (= TR TOVs / Est TR PM Plays)",      tr_tov_rate, 4)
    print()
    _row("Lg Avg TR TOV rate  (= TR_OVERALL_TOV_RATE)",                tr_overall_tov, 4)
    print()
    _row("TR PPP baseline  (volume dependent)",                        baseline_ppp, 4)
    _row("xTOV  (= TR Poss × TR_OVERALL_TOV_RATE)",                    xtov_tr, 4)
    if not _nan(tr_pm_pts, tr_pm_tovs, prf_base_w_xtov):
        cost     = tr_pm_tovs * tov_pen
        base_neg = -prf_base_w_xtov
        _row("  Est TR playmaking points  (TR PPPA × Est TR PM Plays)", tr_pm_pts, 4)
        _row("  TOV penalty  (TR TOVs × TOV_penalty)",                  cost, 4)
        _row("  Baseline  (−Est TR PM Plays × TR PPP baseline w/ xTOV)", base_neg, 4)
    _row("TR Playmaking PAB  (total)",                                 tr_pab, 4)
    tr_pab_g = tr_pab / gp if not _nan(tr_pab, gp) and gp > 0 else np.nan
    _row("TR Playmaking PAB / G",                                      tr_pab_g, 4)

    # ── OUTPUT ────────────────────────────────────────────────────────────────
    _section("OUTPUT")
    tot_pm_g = (
        sum(x for x in [hc_pab_g, tr_pab_g] if not (isinstance(x, float) and np.isnan(x)))
        if not (_nan(hc_pab_g) and _nan(tr_pab_g)) else np.nan
    )
    _row("HC Playmaking PAB/G",                                        hc_pab_g, 4)
    _row("Transition Playmaking rPC/G",                                 tr_pab_g, 4)
    _row("Playmaking rPC/G  (HC + TR)",                                 tot_pm_g, 4)

    yr = season.split("-")[1]
    csv_path = os.path.join(REPO_ROOT, "assets", "data", "season",
                            f"league-table-20{yr}.csv")
    if os.path.exists(csv_path):
        print()
        print("  Context (from season CSV):")
        csv = pd.read_csv(csv_path, dtype=str)
        csv_row = csv[csv["Player"].apply(_ascii_fold) == _ascii_fold(player_name)]
        if csv_row.empty:
            csv_row = csv[csv["Player"].apply(_ascii_fold).str.contains(
                _ascii_fold(player_name.split()[-1]), regex=False)]
        if not csv_row.empty:
            r = csv_row.iloc[0]
            def csv_f(col):
                v = pd.to_numeric(r.get(col, ""), errors="coerce")
                return float(v) if pd.notna(v) else np.nan
            _row("  Scoring rPC/G",           csv_f("Scoring rPC/g"), 4)
            _row("  Playmaking rPC/G  (CSV)", csv_f("Playmaking rPC/g"), 4)
            _row("  Floor Raising rPC/G",     csv_f("Floor raising rPC/g"), 4)
            _row("  Total rPC/G (adj.)",      csv_f("Total rPC/g (floor raising adj.)"), 4)

    print()
    print("=" * 76)


# ── Top-N compact table ───────────────────────────────────────────────────────

def print_top(season: str, n: int, pipe: dict):
    cfg   = pipe["cfg"]
    pt3b  = pipe["pt3b"]
    pt4   = pipe["pt4"]
    df    = pipe["df"]
    agg3a = pipe["agg3a"]
    tr_agg = pipe["tr_agg"]

    # Build per-player summary
    players = (
        df[["PLAYER_ID", "Player", "nba_trad__GP", "pbp__OffPoss"]]
        .dropna(subset=["PLAYER_ID", "Player"])
        .drop_duplicates(subset=["PLAYER_ID"])
        .set_index("PLAYER_ID")
    )

    rows = []
    for pid, prow in players.iterrows():
        gp   = float(prow["nba_trad__GP"]) if pd.notna(prow["nba_trad__GP"]) else np.nan
        if np.isnan(gp) or gp == 0:
            continue

        hc_pab  = _get(pt3b, pid, "hc_playmaking_pab")
        tr_pm   = _get(pt4,  pid, "playmaking_points_created")
        if np.isnan(hc_pab) and np.isnan(tr_pm):
            continue

        hc_g  = hc_pab / gp if not np.isnan(hc_pab) else 0.0
        tr_g  = tr_pm  / gp if not np.isnan(tr_pm)  else 0.0
        tot_g = hc_g + tr_g

        pm_ex_tov = _get(pt3b, pid, "playmaking_plays_ex_tov")
        act_pppa  = _get(pt3b, pid, "actual_pppa")
        hc_fin    = _get(pt3b, pid, "est_hc_pm_plays_final")
        tr_fin    = _get(pt3b, pid, "est_tr_pm_plays_final")

        rows.append({
            "Player":     prow["Player"],
            "GP":         int(gp),
            "PM Plays/g": (pm_ex_tov + _get(pt3b, pid, "playmaking_tovs")) / gp
                          if not np.isnan(_get(pt3b, pid, "total_playmaking_plays")) else np.nan,
            "HC PM/g":    hc_fin / gp if not np.isnan(hc_fin) else np.nan,
            "TR PM/g":    tr_fin / gp if not np.isnan(tr_fin) else np.nan,
            "PPPA":       act_pppa,
            "HC PM rPC/g": hc_g,
            "TR PM rPC/g": tr_g,
            "PM rPC/g":    tot_g,
        })

    top = (
        pd.DataFrame(rows)
        .sort_values("PM rPC/g", ascending=False)
        .head(n)
        .reset_index(drop=True)
    )

    _header(f"Top {n} Playmaking rPC/G  —  {season} Regular Season")
    print()

    W = [4, 26, 4, 9, 7, 7, 9, 9, 9, 9]
    hdrs = ["#", "Player", "GP", "PM Plays/g", "HC/g", "TR/g",
            "PPPA", "HC rPC/g", "TR rPC/g", "PM rPC/g"]
    header_row = "  " + "  ".join(f"{h:>{w}}" for h, w in zip(hdrs, W))
    print(header_row)
    print("  " + "─" * (sum(W) + 2 * len(W)))

    for i, row in top.iterrows():
        def fv(v, d=2): return f"{v:.{d}f}" if (not isinstance(v, float) or not np.isnan(v)) else "—"
        print("  " +
              f"{i+1:>{W[0]}}  "
              f"{row['Player']:<{W[1]}}  "
              f"{row['GP']:>{W[2]}}  "
              f"{fv(row['PM Plays/g']):>{W[3]}}  "
              f"{fv(row['HC PM/g']):>{W[4]}}  "
              f"{fv(row['TR PM/g']):>{W[5]}}  "
              f"{fv(row['PPPA'], 4):>{W[6]}}  "
              f"{fv(row['HC PM rPC/g']):>{W[7]}}  "
              f"{fv(row['TR PM rPC/g']):>{W[8]}}  "
              f"{fv(row['PM rPC/g']):>{W[9]}}"
              )

    print()
    print(f"  LG_AVG_PPPA = {agg3a['LG_AVG_PPPA']:.4f}  |  "
          f"TR_PPP_RATIO = {tr_agg['TR_PPP_RATIO']:.4f}  |  "
          f"lg_avg_ob_tov_rate = {agg3a['lg_avg_onball_tov_rate']:.4f}  |  "
          f"HC_PPP_w_tov = {agg3a['HC_PPP_w_tov_penalty']:.4f}")
    print()
    print("=" * 76)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Trace or compare playmaking calculations for a given season."
    )
    parser.add_argument("--season", required=True,
                        help='e.g. "2024-25"')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--player",
                       help='Player name or partial match (case-insensitive)')
    group.add_argument("--top", type=int, metavar="N",
                       help='Show compact table for top N playmaking rPC/g players')
    args = parser.parse_args()

    print(f"Loading pipeline for {args.season}...", end=" ", flush=True)
    pipe = _run_pipeline(args.season)
    print("done.")

    if args.player:
        pid, name = _find_player(pipe["df"], args.player)
        print_trace(args.season, name, pid, pipe)
    else:
        print_top(args.season, args.top, pipe)


if __name__ == "__main__":
    main()
