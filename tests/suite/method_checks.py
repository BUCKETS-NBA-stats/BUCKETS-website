"""
Part M (--method only). The method itself: run before pushing a change to the calculations.

1. Pipeline pieces on 2024-25 (a full, finished season): the calculation's steps rerun in memory, checked
   against each other and against the season CSV.
2. Rebuild: every past season rebuilt from its staging and raw files with today's code, into a scratch
   folder, and compared with the committed season CSV, shot chart and rates files. Catches a method change
   pushed without rebuilding. (The current season isn't rebuilt: the nightly run rebuilds it with the
   current code, and dev's raw files for it may be older than prod's.)
"""

import json
import os
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

import scripts.calculate.build_season as bs
import scripts.calculate.shot_zones as sz
import scripts.calculate.volume_baseline as vb
from scripts.calculate.config import build_config

from .core import POSS_MIN, RAW_DIR, REPO_ROOT, STAGING_DIR, Season, check, num, season_csv

P = "M"
PRIMARY = Season("2024-25", False)


# ── 1. pipeline pieces on 2024-25 ──────────────────────────────────────────────────────────────────────

def pieces():
    s = PRIMARY
    stg = pd.read_parquet(s.staging_path)
    cfg = build_config(os.path.join(s.raw, "pbp_league_averages.json"))
    with open(os.path.join(s.raw, "pct_ast_pts_in_pa.json"), encoding="utf-8") as fh:
        bs.passing_config(cfg, s.season, json.load(fh)["values"]["PCT_AST_PTS_IN_PA"], stg)
    stg = bs.compute_scoring_share_of_tov(stg)
    pt1a = {pt["slug"]: bs.phase1a_playtype(stg, pt["slug"]) for pt in bs.PLAYTYPES}
    pt2, tr_agg = bs.phase2_transition(stg, cfg)
    pt3a, agg3a = bs.phase3a_passing(stg, pt1a, pt2, cfg)
    pt3b = bs.phase3b_passing(pt3a, tr_agg["TR_PPP_RATIO"], cfg, agg3a["CN_PPP_RATIO"])
    ob = bs.onball_averages(pt1a, pt3b, cfg)
    pt3b = bs.hc_playmaking_pab(pt3b, ob, cfg)
    csv = season_csv(s).copy()
    csv["_pid"] = csv["Player"].map(pt3a.set_index("Player")["PLAYER_ID"].to_dict())

    def per_player(name, col, expected, has, tol=0.01):
        """CSV column/g x Games against each player's expected total, within tol per game."""
        lines = []
        rows = csv[csv[has] == "True"] if has else csv
        for _, r in rows.iterrows():
            pid = r["_pid"]
            g, v = pd.to_numeric(r["Games"], errors="coerce"), pd.to_numeric(r[col], errors="coerce")
            if pd.isna(pid) or pid not in expected.index or pd.isna(g) or g == 0 or pd.isna(v) or pd.isna(expected[pid]):
                continue
            if abs(v * g - expected[pid]) > tol * g:
                lines.append(f"{r['Player']}: CSV {v * g:.3f}, from the steps {expected[pid]:.3f}")
        check(P, f"{s.key}: {name}", not lines, lines)

    ob_sc_pts, ob_sc_plays = pd.Series(dtype=float), pd.Series(dtype=float)
    for k in ["iso", "prballhandler", "postup", "misc"]:
        t = pt1a[k].set_index("PLAYER_ID")
        ob_sc_pts, ob_sc_plays = ob_sc_pts.add(t["pts"], fill_value=0.0), ob_sc_plays.add(t["scoring_plays"], fill_value=0.0)
    p3 = pt3b.set_index("PLAYER_ID")
    tr = pt2.set_index("PLAYER_ID")
    tr_pm = p3[["est_tr_pm_pts", "est_tr_pm_plays_final"]].reindex(tr.index).fillna(0.0)
    per_player("On-ball PC = his on-ball scoring points + on-ball passing points", "On-ball PC/g",
               ob_sc_pts.add(p3["est_ob_pm_pts"], fill_value=0.0), "Has data? On-ball")
    per_player("On-ball plays = his on-ball scoring plays + on-ball passing plays", "On-ball Plays/g",
               ob_sc_plays.add(p3["est_ob_pm_plays"], fill_value=0.0), "Has data? On-ball")
    per_player("Transition PC = his transition scoring + passing points", "Transition PC/g",
               tr["pts"].add(tr_pm["est_tr_pm_pts"], fill_value=0.0), "Has data? Transition")
    per_player("Transition plays = his transition scoring + passing plays", "Transition Plays/g",
               tr["scoring_plays"].add(tr_pm["est_tr_pm_plays_final"], fill_value=0.0), "Has data? Transition")

    # Volume credit (off-ball play types, putbacks, transition)
    bad = {k: v for k, v in cfg["VOLUME_SHARE"].items() if not 0.0 <= v <= 1.0}
    check(P, "Volume shares in [0, 1] for the seven play types and connective passing",
          not bad and set(cfg["VOLUME_SHARE"]) == set(vb.VOLUME_KEYS) | {"connective"}, [f"{k}: {v}" for k, v in bad.items()])
    pos = vb.load_positions(os.path.join(s.raw, "bbref_positions.parquet"))
    vol_plays = {k: pt1a[k].set_index("PLAYER_ID")["scoring_plays"] for k in vb.OFFBALL_KEYS}
    vol_plays["transition"] = tr["scoring_plays"].add(p3["est_tr_pm_plays_final"].reindex(tr.index).fillna(0.0))
    vol = vb.expected_plays(stg, vol_plays, pos, cfg)
    vp = vol.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    poss = stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    poss = poss.set_index(poss["PLAYER_ID"].astype("int64"))["pbp__OffPoss"]
    qual = vp[poss.reindex(vp.index).fillna(0) >= POSS_MIN]
    check(P, f"{s.key}: every player with {POSS_MIN}+ possessions and play-type data has a position",
          not qual["position_index"].isna().any(), [f"player {p}" for p in qual.index[qual["position_index"].isna()]])
    sums = vol.groupby("key")[["plays", "expected"]].sum()
    err = (sums["plays"] - sums["expected"]).abs()
    check(P, f"{s.key}: expected plays add up to actual plays in each play type", err.max() < 1e-6,
          [f"{k}: off by {e:.2e}" for k, e in err[err >= 1e-6].items()])

    def group_pc(slugs):
        """rPC of a group of play types: points + penalty x turnovers - net baseline, where the baseline mixes
        the play type's net average and the on-ball one by his volume above or below expected."""
        tot = pd.Series(dtype=float)
        pen = cfg["TOV_PENALTY"]
        for k in slugs:
            t = pt1a[k].set_index("PLAYER_ID")
            t.index = t.index.astype("int64")
            v = vol[vol["key"] == k].set_index("PLAYER_ID")
            n = v["plays"]
            pts, tovs = t["pts"].reindex(v.index).fillna(0.0), t["scoring_tovs"].reindex(v.index).fillna(0.0)
            net = (t["pts"].sum() + pen * t["scoring_tovs"].sum()) / t["scoring_plays"].sum()
            x = cfg["VOLUME_SHARE"][k] * (n - v["expected"])
            tot = tot.add(pts + pen * tovs - ((n - x) * net + x * ob["OB_NET_PPP"]), fill_value=0.0)
        return tot

    # Space and Crash share Roll/Pop (rolls in Crash, pops in Space), so they're checked together
    csv["_space_crash"] = num(csv, "Off-ball: Space rPC/g").fillna(0.0) + num(csv, "Off-ball: Crash rPC/g").fillna(0.0)
    per_player("Space + Crash rPC = its play types' points with volume credit", "_space_crash",
               group_pc(["spotup", "offscreen", "handoff", "prrollman", "cut", "offrebound"]), "Has data? Off-ball: Space")

    # Passers' shares of assisted points within one dribble: in [0, 1], averaging PCT_AST_PTS_IN_PA
    sh = bs.ast_pts_within_dribble(stg, cfg)
    ap = bs.made_shot_ast_pts(stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"), cfg)
    lg = float((sh * ap.reindex(sh.index)).sum() / ap.sum())
    check(P, f"{s.key}: passers' shares of assisted points within one dribble in [0, 1], averaging PCT_AST_PTS_IN_PA",
          bool(sh.between(0, 1).all()) and abs(lg / cfg["PCT_AST_PTS_IN_PA"] - 1) < 0.001 and stg["pbp_ast__PTS"].sum() > 0,
          f"range {sh.min():.3f} to {sh.max():.3f}, league {lg:.4f} vs {cfg['PCT_AST_PTS_IN_PA']:.4f}")

    # Scoring turnovers by play type: within 0 and the play type's turnovers; his half-court play types add up
    # to ScoringShareOfTOV x their turnovers; non-pass share higher in ISO than PnR ball handler
    hs = [pt["slug"] for pt in bs.PLAYTYPES]
    T = pd.DataFrame({k: stg[f"nba_pt_{k}__TOV"] for k in hs}).fillna(0.0)
    S = pd.DataFrame({k: stg[f"hc_scoring_tovs__{k}"] for k in hs})
    out = ~((S >= -1e-9) & (S <= T + 1e-9))
    terr = (S.sum(axis=1) - stg["ScoringShareOfTOV"] * T.sum(axis=1)).abs()
    r_iso, r_pnr = float(S["iso"].sum() / T["iso"].sum()), float(S["prballhandler"].sum() / T["prballhandler"].sum())
    check(P, f"{s.key}: scoring turnovers by play type within its turnovers, adding up to his scoring share; "
             f"league non-pass share higher in ISO than PnR",
          not out.any().any() and terr.max() < 1e-6 and r_iso > r_pnr,
          [f"{int(out.sum().sum())} cells out of range", f"{int((terr > 1e-6).sum())} players off, max {terr.max():.3f}",
           f"ISO {r_iso:.2f}, PnR ball handler {r_pnr:.2f}"])

    zone_estimate(stg)
    from .season_checks import TIGHT, value_ranges
    value_ranges(s, season_csv(s), TIGHT, "values within the limits 2024-25 was tuned to (Poss >= 600)", part=P)


def zone_estimate(stg):
    """Each player's estimated attempts by zone in each play type (scripts/calculate/shot_zones.py)."""
    zs = stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
    cols = {}
    for k in sz.SLUGS:
        for a, b in (("fga", "FGA"), ("fgm", "FGM"), ("fg3m", "FG3M")):
            cols[f"{a}_{k}"] = zs[f"nba_pt_{k}__{b}"]
    zin = pd.DataFrame(cols, index=zs.index)
    sz.zone_inputs(zs, zin)
    zin = pd.concat([zin, pd.DataFrame({f"{k}_{x}": zs[f"nba_trk__{k}_{x}"] for k in ("cs", "pu")
                                        for x in ("FG2A", "FG2M", "FG3A", "FG3M")})], axis=1).astype(float)
    est = sz.estimate(zin)
    att, mk = est["att"], est["mk"]
    ptf = sum(zin.loc[att.index, f"fga_{k}"].fillna(0) for k in sz.SLUGS)
    real = pd.DataFrame({z: zin.loc[att.index, f"share_{b}"] for z, b in zip(sz.ZONES, sz.ZONE_KEYS)})
    real = real.div(real.sum(axis=1), axis=0).mul(ptf, axis=0)
    # A few low-volume players' play-type numbers can't hold their zone totals, so the league and players
    # with 200+ play-type attempts are checked
    zd = (att.T.groupby(level=1).sum().T[sz.ZONES] - real).abs()
    lg_off = float(zd.values.sum() / 2 / ptf.sum())
    rel = (zd.sum(axis=1) / 2 / ptf)[ptf >= 200]
    # within half an attempt: a play type with under 1 attempt whose makes are all threes can't hold 3PM / 3P%
    perr = max(float((att.loc[:, k].sum(axis=1) - zin.loc[att.index, f"fga_{k}"].fillna(0)).abs().max()) for k in sz.SLUGS)
    mkerr = float((mk - att).max().max())
    lines = []
    if lg_off >= 0.002:
        lines.append(f"league: {lg_off:.4%} of shots off their real zone (limit 0.2%)")
    lines += [f"player {p}: {r:.2%} of his shots off (limit 3%)" for p, r in rel[rel > 0.03].items()]
    if perr > 0.5:
        lines.append(f"attempts differ from his FGA in a play type by up to {perr:.3f}")
    if mkerr > 1e-6:
        lines.append(f"makes exceed attempts by up to {mkerr:.4f}")
    check(P, f"{PRIMARY.key}: estimated zone attempts match his real zones and his FGA in each play type; makes "
             f"never exceed attempts", not lines, lines)
    two0, three0 = sz._start_grid()
    obr = [sz.SLUGS.index(k) for k in ("iso", "prballhandler", "misc")]
    pu = sz.SLUGS.index("postup")
    check(P, "Zone estimate starts ISO, PnR ball handler and Misc with no catch-and-shoot shots; Post-Up with no "
             "catch-and-shoot threes",
          bool((three0[obr, 0] == 0).all() and (two0[obr][:, [2, 4]] == 0).all() and three0[pu, 0] == 0))
    f = est["lg"]["fg_factor"]
    check(P, f"{PRIMARY.key}: league 2P% factor by play type within [0.6, 1.4]", bool(((f >= 0.6) & (f <= 1.4)).all()),
          f"{dict(zip(sz.SLUGS, np.round(f, 2)))}")


# ── 2. rebuild every past season and compare ───────────────────────────────────────────────────────────

def _compare(label, committed, rebuilt) -> list[str]:
    """Files equal as text, or (numbers) within 1e-9 relative."""
    if not os.path.exists(rebuilt):
        return [f"{label}: not rebuilt"]
    if committed.endswith(".parquet"):
        a, b = pd.read_parquet(committed), pd.read_parquet(rebuilt)
        a, b = a.astype(str).where(a.notna(), ""), b.astype(str).where(b.notna(), "")
    else:
        a = pd.read_csv(committed, dtype=str, keep_default_na=False, na_filter=False)
        b = pd.read_csv(rebuilt, dtype=str, keep_default_na=False, na_filter=False)
    if list(a.columns) != list(b.columns):
        extra, gone = sorted(set(b.columns) - set(a.columns)), sorted(set(a.columns) - set(b.columns))
        return [f"{label}: columns differ (new {extra[:5]}, gone {gone[:5]}, or order)"]
    if len(a) != len(b):
        return [f"{label}: {len(a)} rows committed, {len(b)} rebuilt"]
    lines = []
    for c in a.columns:
        x, y = a[c].to_numpy(), b[c].to_numpy()
        diff = x != y
        if not diff.any():
            continue
        xn, yn = pd.to_numeric(pd.Series(x[diff]), errors="coerce"), pd.to_numeric(pd.Series(y[diff]), errors="coerce")
        close = (xn.notna() & yn.notna() & ((xn - yn).abs() <= 1e-9 * np.maximum(1.0, xn.abs()))).to_numpy()
        n = int((~close).sum())
        if n:
            i = int(np.flatnonzero(diff)[np.flatnonzero(~close)[0]])
            who = a["Player"].iat[i] if "Player" in a.columns else a.iloc[i, 0]
            lines.append(f"{label}: {c} differs in {n} rows, e.g. {who}: committed {x[i]!r}, rebuilt {y[i]!r}")
    return lines


def rebuild_one(season: str, with_playoffs: bool) -> list[str]:
    """Worker: rebuild one season's regular season (and its playoffs) into a scratch folder; compare."""
    import contextlib
    import io
    sys.path.insert(0, REPO_ROOT)
    import scripts.calculate.build_season as b
    lines = []
    with tempfile.TemporaryDirectory(prefix="buckets_rebuild_") as tmp:
        b.rates_path = lambda s: os.path.join(tmp, f"{s}__regular__rates.parquet")   # keep the committed one
        for po in ([False, True] if with_playoffs else [False]):
            s = Season(season, po)
            out, chart = os.path.join(tmp, os.path.basename(s.csv_path)), os.path.join(tmp, os.path.basename(s.chart_path))
            sys.argv = ["build_season.py", "--season", season, "--season-type", s.season_type,
                        "--output", out, "--shot-chart-output", chart]
            log = io.StringIO()
            try:
                with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                    b.main()
            except BaseException as e:  # noqa: BLE001
                lines.append(f"{s.key}: rebuild failed: {type(e).__name__}: {e}")
                continue
            lines += _compare(f"{s.key} season CSV", s.csv_path, out)
            lines += _compare(f"{s.key} shot chart", s.chart_path, chart)
            if not po:
                lines += _compare(f"{s.key} rates", os.path.join(STAGING_DIR, f"{season}__regular__rates.parquet"),
                                  b.rates_path(season))
                # The title baseline, against the rebuilt league-baseline file
                t_out = os.path.join(tmp, "title-" + os.path.basename(s.csv_path))
                sys.argv = ["build_season.py", "--season", season, "--season-type", s.season_type,
                            "--baseline", "title", "--output", t_out, "--league-input", out]
                try:
                    with contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                        b.main()
                except BaseException as e:  # noqa: BLE001
                    lines.append(f"{s.key} title baseline: rebuild failed: {type(e).__name__}: {e}")
                    continue
                lines += _compare(f"{s.key} title baseline", s.title_path, t_out)
    return lines


def rebuild(seasons: list[Season], current: str, workers: int):
    past = sorted({s.season for s in seasons if s.season != current})
    has_po = {s.season for s in seasons if s.playoffs}
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = {season: ex.submit(rebuild_one, season, season in has_po) for season in past}
        for season, fut in futs.items():
            try:
                lines = fut.result()
            except Exception as e:  # noqa: BLE001
                lines = [f"worker failed: {type(e).__name__}: {e}"]
            label = season + (" and its playoffs" if season in has_po else "")
            check(P, f"{label}: rebuilt with today's code, matches the committed files", not lines, lines)
