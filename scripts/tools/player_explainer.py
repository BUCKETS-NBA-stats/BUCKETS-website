"""
scripts/tools/player_explainer.py

One-page report on how a player-season's relative points created add up: on ball (scoring, half-court
passing, the baseline with his on-ball volume), off ball (one row per play type) and transition, then the
total. An offline tool: it isn't part of the daily run or the website.

    .venv/Scripts/python scripts/tools/player_explainer.py                      window with dropdowns
    .venv/Scripts/python scripts/tools/player_explainer.py --season 2024-25 --player "Stephen Curry"
    .venv/Scripts/python scripts/tools/player_explainer.py --season 2024-25 --season-type Playoffs --player "Jalen Brunson"

Each report reruns the season's calculations in memory from the staging and raw files, with the same
functions as build_season.py (nothing is written to the repo), and checks its totals against the season
CSV. The wording is fixed text with branches (above or below expected volume, padding target, missing
position, estimated play types, empty contexts, regular season or playoffs); nothing is generated. A playoff
report also says who he played and how their defences moved his baselines.

Args:
    --season       e.g. 2024-25 (with --player: write the report without opening the window)
    --season-type  "Regular Season" (default) or "Playoffs"
    --player       name as in the season CSV
    --data-root    clone whose assets/data holds staging, raw and season files (default: this repo)
    --out-dir      folder for reports (default: an "explainers" folder next to the data root)
    --no-open      don't open the report in the browser

Writes {out-dir}/{player} {season}.html ("{player} {season} playoffs.html" for the playoffs), one printable page.
"""

import argparse
import html
import json
import os
import sys
import webbrowser

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs  # noqa: E402
import scripts.calculate.onball_volume as ov  # noqa: E402
import scripts.calculate.passer_shooter_split as pss  # noqa: E402
import scripts.calculate.shot_quality as sq  # noqa: E402
import scripts.calculate.volume_baseline as vb  # noqa: E402
from scripts.calculate.config import build_config  # noqa: E402

SEASON_TYPES = {"Regular Season": ("regular", "RS"), "Playoffs": ("playoffs", "Playoffs")}
EST_THRESHOLD = 10.0          # % of play-type plays estimated above which we flag him (as the website does)

OFFBALL = [("prrollman", "Roll/pop"), ("handoff", "Handoff"), ("spotup", "Spot-up"),
           ("offscreen", "Off-screen"), ("cut", "Cut"), ("offrebound", "Putbacks")]
ONBALL = ["iso", "prballhandler", "postup", "misc"]


# ── Season calculations (the same steps as build_season.main, kept in memory) ────────────────────────

def season_csv_path(data_root: str, season: str, season_type: str = "Regular Season") -> str:
    end = "-playoffs" if season_type == "Playoffs" else ""
    return os.path.join(data_root, "assets", "data", "season", f"league-table-20{season.split('-')[1]}{end}.csv")


def list_seasons(data_root: str, season_type: str = "Regular Season") -> list[str]:
    """Seasons with a staging file and a season CSV for this season type."""
    slug = SEASON_TYPES[season_type][0]
    d = os.path.join(data_root, "assets", "data", "staging")
    found = sorted(f.split("__")[0] for f in os.listdir(d) if f.endswith(f"__{slug}.parquet"))
    return [s for s in found if os.path.exists(season_csv_path(data_root, s, season_type))]


def list_players(data_root: str, season: str, season_type: str = "Regular Season") -> list[str]:
    csv = pd.read_csv(season_csv_path(data_root, season, season_type), usecols=["Player", "Possessions"])
    return sorted(csv["Player"].dropna().astype(str).unique())


def compute_season(data_root: str, season: str, season_type: str = "Regular Season") -> dict:
    """Run the season's phases in memory. Returns the frames and league values the report needs."""
    slug, label = SEASON_TYPES[season_type]
    playoffs = slug == "playoffs"
    raw = os.path.join(data_root, "assets", "data", "raw", season, slug)
    # The playoffs use the regular season's share of assisted points within one dribble
    pct_path = os.path.join(data_root, "assets", "data", "raw", season, "regular", "pct_ast_pts_in_pa.json")
    stg_path = os.path.join(data_root, "assets", "data", "staging", f"{season}__{slug}.parquet")
    rates_path = os.path.join(data_root, "assets", "data", "staging", f"{season}__regular__rates.parquet")
    need = [stg_path, os.path.join(raw, "ctg_league_averages.json"), pct_path,
            os.path.join(raw, "bbref_positions.parquet")]
    if playoffs:
        need += [rates_path, os.path.join(raw, "nba_player_opponents.parquet"),
                 os.path.join(raw, "nba_opponent_defense.parquet")]
    for p in need:
        if not os.path.exists(p):
            raise FileNotFoundError(f"Missing input: {p}")

    df = pd.read_parquet(stg_path)
    with open(pct_path, encoding="utf-8") as f:
        pct = json.load(f)
    cfg = build_config(os.path.join(raw, "ctg_league_averages.json"))
    bs.passing_config(cfg, season, pct["values"]["PCT_AST_PTS_IN_PA"], None if playoffs else df)
    rs = None
    if playoffs:   # as build_season.main: regular-season values per player, and his opponents' defences
        rs = pd.read_parquet(rates_path).set_index("PLAYER_ID")
        cfg["RS_RATES"] = rs
        cfg["OPP_FACTOR"] = bs.opponent_factor(raw)

    df = bs.compute_scoring_share_of_tov(df)
    if playoffs:
        df["ScoringShareOfTOV"] = (df["PLAYER_ID"].astype("int64").map(rs["scoring_share_of_tov"])
                                   .fillna(df["ScoringShareOfTOV"]))
    pt1a = {p["slug"]: bs.phase1a_playtype(df, p["slug"]) for p in bs.PLAYTYPES}
    pt2, tr_agg = bs.phase2_transition(df, cfg)
    if playoffs:
        tr_agg["TR_PPP_RATIO"] = float(rs["TR_PPP_RATIO"].iloc[0])

    shot_q, sq_split = None, None
    xfg = season >= cfg["XFG_FIRST_SEASON"]
    if xfg:
        shots = sq.load_shot_quality(os.path.join(raw, "nba_shot_quality.parquet"))
        parts = (rs["passer_part"].dropna(), rs["shooter_part"].dropna()) if playoffs else None
        sq_split = pss.split(shots, cfg, parts=parts)
        shot_q = sq.shot_quality_estimate(shots, cfg, shooters_part=sq_split["shooters_part"],
                                          prior=rs["sq_estimate"].dropna() if playoffs else None)
    pt3a, agg3a = bs.phase3a_passing(df, pt1a, pt2, cfg, shot_quality=shot_q)
    pt3b = bs.phase3b_passing(pt3a, tr_agg["TR_PPP_RATIO"], cfg, agg3a["CN_PPP_RATIO"])
    ob = bs.onball_averages(pt1a, pt3b, cfg)
    pt3b = bs.hc_playmaking_pab(pt3b, ob, cfg)

    positions = vb.load_positions(os.path.join(raw, "bbref_positions.parquet"))
    tr_pm = pt3b.set_index("PLAYER_ID")["est_tr_pm_plays_final"]
    tr_plays = pt2.set_index("PLAYER_ID")["scoring_plays"]
    tr_plays = tr_plays + tr_pm.reindex(tr_plays.index).fillna(0.0)
    vol_plays = {k: pt1a[k].set_index("PLAYER_ID")["scoring_plays"] for k in vb.OFFBALL_KEYS}
    vol_plays["transition"] = tr_plays
    vol = vb.expected_plays(df, vol_plays, positions, cfg)
    expected = {k: vol[vol["key"] == k].set_index("PLAYER_ID")["expected"] for k in vb.VOLUME_KEYS}
    cn_plays = pt3b.set_index("PLAYER_ID")["est_cn_pm_plays"]
    cn_plays.index = cn_plays.index.astype("int64")
    expected["connective"] = vb.expected_one(df, cn_plays, positions, cfg, "connective")
    pt3b = bs.connective_pab(pt3b, ob, cfg, cfg["VOLUME_SHARE"]["connective"], expected["connective"])

    sq_adj = pd.DataFrame()
    if sq_split is not None:
        w8 = pss.playtype_weights(pct["intermediate"]["transition_cs_fraction"])
        stg1 = df.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
        stg1 = stg1.set_index(stg1["PLAYER_ID"].astype("int64"))
        fgm = pd.DataFrame({s: stg1[f"nba_pt_{s}__FGM"] for s in w8})
        ids = {s: (pt1a[s]["PLAYER_ID"] if s != "transition" else pt2["PLAYER_ID"]).astype("int64") for s in w8}
        has_row = pd.DataFrame({s: pd.Series(True, index=pd.Index(ids[s].unique())) for s in w8}).fillna(False)
        sq_adj, _ = pss.spread(sq_split["from_passers"], fgm, has_row, w8)

    def adj(s):
        return sq_adj[s] if s in sq_adj.columns else None

    pt1b = {}
    for p in bs.PLAYTYPES:
        s = p["slug"]
        if s in vb.OFFBALL_KEYS:
            pt1b[s] = bs.phase1b_playtype(pt1a[s], ob, cfg, share=cfg["VOLUME_SHARE"][s], expected=expected[s],
                                          sq_adj=adj(s))
        else:
            pt1b[s] = bs.phase1b_playtype(pt1a[s], ob, cfg, sq_adj=adj(s))
    pt4 = bs.phase4_transition(pt2, pt3b, ob, cfg, share=cfg["VOLUME_SHARE"]["transition"],
                               expected=expected["transition"], sq_adj=adj("transition"))

    # On-ball volume part, for the same players as phase6_assemble
    base = (df[["PLAYER_ID", "pbp__OffPoss"]].dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
            .set_index("PLAYER_ID"))
    poss = base["pbp__OffPoss"]
    pm3 = pt3b.set_index("PLAYER_ID")["est_ob_pm_plays"].reindex(base.index).fillna(0.0)
    cn3 = pt3b.set_index("PLAYER_ID")["est_cn_pm_plays"].reindex(base.index).fillna(0.0)
    ob_plays = bs._sum_pt1b(pt1b, ONBALL, "scoring_plays").reindex(base.index).fillna(0.0) + pm3

    def in_any(slugs):
        ids = set()
        for s in slugs:
            ids.update(pt1b[s]["PLAYER_ID"].astype(int).tolist())
        return pd.Series(base.index.isin(ids), index=base.index)

    has = (in_any(ONBALL) | (pm3 > 0) | in_any([s for s, _ in OFFBALL])
           | (cn3 > 0) | pd.Series(base.index.isin(pt4["PLAYER_ID"].astype(int)), index=base.index))
    vol_ok = has & (poss.fillna(0.0) > 0)
    vol_df, vol_info = ov.onball_volume(ob_plays, poss, vol_ok, cfg)

    opp_games = None
    if playoffs:   # each player's opponents: games and minutes against each, and their regular-season defence
        og = pd.read_parquet(os.path.join(raw, "nba_player_opponents.parquet"))
        og = og[og["MIN"] > 0]
        opp_games = og.groupby(["PLAYER_ID", "OPP"]).agg(games=("GAME_ID", "nunique"), mins=("MIN", "sum"),
                                                         first=("GAME_ID", "min")).reset_index()
    d = (pd.read_parquet(os.path.join(raw, "nba_opponent_defense.parquet")) if playoffs else None)
    rs_avg = None
    if playoffs:   # the regular season's averages, where each playoff baseline starts (docs/playoffs_plan.md)
        R = compute_season(data_root, season, "Regular Season")
        rs_avg = {s: float(R["pt1b"][s]["tab_avg_scoring_ppp"].iloc[0]) for s, _ in OFFBALL}
        rs_avg["onball"] = R["ob"]["OB_AVG_PPP"]
        rs_avg["transition"] = float(R["pt4"]["lg_tr_avg_ppp"].iloc[0])
        rs_avg["connective"] = float(R["pt3b"]["cn_lg_avg_ppp"].iloc[0])

    csv = pd.read_csv(season_csv_path(data_root, season, season_type), keep_default_na=False, na_values=[""],
                      float_precision="round_trip", low_memory=False)
    return {"season": season, "season_type": season_type, "label": label, "playoffs": playoffs, "cfg": cfg,
            "ob": ob, "tr_agg": tr_agg, "lg_pppa": agg3a["LG_AVG_PPPA"], "xfg": xfg, "df": df, "pt1b": pt1b,
            "pt3b": pt3b, "pt4": pt4, "vol": vol_df, "vol_ok": vol_ok, "vol_info": vol_info,
            "positions": positions, "csv": csv, "rs": rs, "opp_games": opp_games, "defense": d,
            "rs_avg": rs_avg}


# ── One player's figures ─────────────────────────────────────────────────────────────────────────────

def _row(frame: pd.DataFrame, pid: int):
    r = frame[frame["PLAYER_ID"].astype("int64") == pid]
    return r.iloc[0] if len(r) else None


def opponents(S: dict, pid: int) -> dict:
    """His playoff opponents in the order he met them, and their regular-season defence against the league's."""
    d = S["defense"].set_index("TEAM")
    lg = (d["DEF_RATING"] * d["POSS"]).sum() / d["POSS"].sum()
    g = S["opp_games"][S["opp_games"]["PLAYER_ID"] == pid].sort_values("first")
    f_all = S["cfg"]["OPP_FACTOR"]
    return {"opps": [(o, int(n)) for o, n in zip(g["OPP"], g["games"])], "opp_f": float(f_all.get(pid, 1.0)),
            "lg_drtg": lg,
            "opp_drtg": float(f_all.get(pid, 1.0)) * lg}


def _opp_k(S: dict, frame: pd.DataFrame, plays: pd.Series, pid: int) -> float:
    """His opponent scale in one category (build_season.opp_scale; 1 in the regular season)."""
    k = bs.opp_scale(frame["PLAYER_ID"], plays, S["cfg"])
    hit = np.flatnonzero(frame["PLAYER_ID"].astype("int64").to_numpy() == pid)
    return float(k[hit[0]]) if len(hit) else 1.0


def player_figures(S: dict, player: str) -> dict:
    """Every number the report shows, worked out the way the report explains it."""
    cfg, ob, csv = S["cfg"], S["ob"], S["csv"]
    pen = cfg["CTG_TOV_PENALTY"]
    obn = ob["OB_NET_PPP"]
    row = csv[csv["Player"] == player]
    if not len(row):
        raise KeyError(f"{player} isn't in the {S['season']} season CSV")
    row = row.iloc[0]
    st = S["df"][S["df"]["Player"] == player].dropna(subset=["PLAYER_ID"])
    pid = int(st["PLAYER_ID"].iloc[0])
    st = st.iloc[0]

    F = {"player": player, "season": S["season"], "team": row["Tm"], "games": float(row["Games"]),
         "poss": float(row["Possessions"]) if pd.notna(row["Possessions"]) else 0.0,
         "position": S["positions"].get(pid, np.nan), "est_share": float(row.get("Estimated play-type share", 0) or 0),
         "pen": pen, "obn": obn, "ob_avg": ob["OB_AVG_PPP"], "ob_tov_rate": ob["OB_TOV_RATE"], "xfg": S["xfg"],
         "csv": row, "playoffs": S["playoffs"], "lg_pppa": S["lg_pppa"], "ob_tov": ob["OB_TOV_RATE"]}
    if S["playoffs"]:
        F.update(opponents(S, pid))

    # On-ball scoring
    sc = {k: 0.0 for k in ("plays", "pts", "tovs", "sq", "opp", "opp_base")}
    for s in ONBALL:
        r = _row(S["pt1b"][s], pid)
        if r is not None:
            sc["plays"] += r["scoring_plays"]
            sc["pts"] += r["pts"]
            sc["tovs"] += r["scoring_tovs"]
            sc["sq"] += r["sq_adj"]
            # Playoffs: the points in his baseline go up or down with his opponents' defences
            fr = S["pt1b"][s]
            base_pts = r["scoring_plays"] * ob["OB_AVG_PPP"]
            sc["opp_base"] += base_pts
            sc["opp"] += base_pts * (_opp_k(S, fr, fr["scoring_plays"], pid) - 1)
    sc["net"] = sc["pts"] + pen * sc["tovs"]
    F["ob_sc"] = sc

    # Passing
    p = _row(S["pt3b"], pid)
    pm = {"passes": 0.0, "pts": 0.0, "actual": 0.0, "target": S["lg_pppa"], "pad": 0.0, "padded_rate": 0.0,
          "padded_pts": 0.0, "bad": 0.0, "plays": 0.0, "hc_plays": 0.0, "hc_pts": 0.0, "hc_padded": 0.0,
          "hc_bad": 0.0, "hc_rto": 0.0, "rto": 0.0, "tr_plays": 0.0, "tr_bad": 0.0, "share": cfg["PCT_AST_PTS_IN_PA"], "hc_adj": 0.0,
          "cn_plays": 0.0, "cn_padded": 0.0}
    if p is not None:
        pm.update(passes=p["playmaking_plays_ex_tov"], pts=p["playmaking_pts"], actual=p["actual_pppa"],
                  target=p["pppa_target"], padded_rate=p["pppa_padded"],
                  padded_pts=p["pppa_padded"] * p["playmaking_plays_ex_tov"], bad=p["playmaking_tovs"],
                  plays=p["total_playmaking_plays"], hc_plays=p["est_ob_pm_plays"], hc_pts=p["est_ob_pm_pts"],
                  hc_padded=p["hc_padded_pppa"] * p["est_ob_pm_plays"], hc_bad=p["ob_playmaking_tovs"],
                  hc_rto=p["ob_receiver_tovs"], rto=p["receiver_tovs"],
                  tr_plays=p["est_tr_pm_plays_final"], tr_bad=p["tr_playmaking_tovs"], share=p["ast_pts_share"],
                  hc_adj=p["padding_adj"], cn_plays=p["est_cn_pm_plays"],
                  cn_padded=p["cn_padded_pppa"] * p["est_cn_pm_plays"])
    # Padding's net gain across the league, per on-ball passing play (taken back off every one)
    hc_all = S["pt3b"]["est_ob_pm_plays"]
    pm["hc_adj_rate"] = S["pt3b"]["padding_adj"].sum() / hc_all.sum() if hc_all.sum() > 0 else 0.0
    pm["pad"] = cfg["XFG_PADDING_VOLUME"] if S["xfg"] else cfg["PADDING_VOLUME"]
    pm["hc_net"] = pm["hc_padded"] + pen * (pm["hc_bad"] + pm["hc_rto"])
    pm["opp_base"] = pm["hc_plays"] * ob["OB_AVG_PPP"]
    pm["opp"] = pm["opp_base"] * (_opp_k(S, S["pt3b"], S["pt3b"]["est_ob_pm_plays"], pid) - 1)
    if S["playoffs"]:   # padding target: his regular-season padded rate (the league's where he has none)
        rr = S["rs"]
        v = rr["pppa_padded"].get(pid, np.nan)   # blank for a player with no regular-season passing plays
        pm["rs_rate"] = float(v) if pd.notna(v) else np.nan
        pm["rs_lg"] = float(rr["LG_AVG_PPPA"].iloc[0])
        start = pm["rs_rate"] if pd.notna(pm["rs_rate"]) else pm["rs_lg"]
        # × his opponent factor, then one number for the playoffs in general (the same for every passer)
        pm["gen"] = pm["target"] / (start * F["opp_f"]) if pm["passes"] > 0 else np.nan
    F["pm"] = pm

    # On-ball combined and the baseline
    o = {"plays": sc["plays"] + pm["hc_plays"], "net": sc["net"] + pm["hc_net"]}
    v = S["vol"].loc[pid] if pid in S["vol"].index else None
    o["has_vol"] = bool(S["vol_ok"].get(pid, False))
    info = S["vol_info"]
    E, T, share = info["E"], info["T"], cfg["OB_VOLUME_SHARE"]
    P = F["poss"]
    o.update(E75=E, T75=T, share=share)
    if o["has_vol"]:
        n75 = min(float(v["n75"]), T)
        Ep = E + (1 - share) * (n75 - E)
        raw75 = float(ov.volume_part_per75([n75], E, share, cfg["OB_VOLUME_CURVE"])[0])
        curve = np.poly1d(cfg["OB_VOLUME_CURVE"])
        o.update(n75=float(v["n75"]), Ep75=Ep, exp=E * P / 75, team=(Ep - E) * P / 75, him=(n75 - Ep) * P / 75,
                 v_lo=obn + curve(min(n75, Ep) / T), v_hi=obn + curve(max(n75, Ep) / T),
                 raw=raw75 * P / 75, adj=info["centring"] * P / 75, vol=float(v["vol_total"]))
        o["v_avg"] = obn - raw75 / (n75 - Ep) if abs(n75 - Ep) > 1e-12 else obn + curve(Ep / T)
    else:
        o.update(n75=np.nan, exp=0.0, team=0.0, him=0.0, raw=0.0, adj=0.0, vol=0.0)
    o["opp"], o["opp_base"] = sc["opp"] + pm["opp"], sc["opp_base"] + pm["opp_base"]
    # His on-ball value per play: OB_NET_PPP in the regular season; in the playoffs the on-ball average × his
    # opponent scale (play-weighted over his on-ball play types), plus the turnover charge
    o["k"] = 1 + o["opp"] / o["opp_base"] if o["opp_base"] != 0 else 1.0
    o["val"] = ob["OB_AVG_PPP"] * o["k"] + pen * ob["OB_TOV_RATE"]
    if S["playoffs"]:
        o["rs"] = S["rs_avg"]["onball"]
        o["gen"] = ob["OB_AVG_PPP"] * o["k"] / (o["rs"] * F["opp_f"])
    o["baseline"] = o["plays"] * o["val"] - o["vol"] + sc["sq"] + pm["hc_adj"]
    o["rpc"] = o["net"] - o["baseline"]
    # Split the volume part by plays (league share when he has none), as build_season does
    sc_share = sc["plays"] / o["plays"] if o["plays"] > 0 else None
    if sc_share is None:
        allsc = sum(S["pt1b"][s]["scoring_plays"].sum() for s in ONBALL)
        sc_share = allsc / (allsc + S["pt3b"]["est_ob_pm_plays"].sum())
    o["sc_rpc"] = sc["net"] - (sc["plays"] * obn - o["vol"] * sc_share + sc["sq"] + sc["opp"])
    o["pm_rpc"] = pm["hc_net"] - (pm["hc_plays"] * obn - o["vol"] * (1 - sc_share) + pm["hc_adj"] + pm["opp"])
    F["ob"] = o

    # Off ball
    rows, tot = [], {k: 0.0 for k in ("net", "plays", "exp", "team", "him", "baseline", "rpc", "pts", "tovs", "rto",
                                    "sq", "opp", "opp_base")}
    for s, name in OFFBALL:
        r = _row(S["pt1b"][s], pid)
        if r is None:
            continue
        sh = cfg["VOLUME_SHARE"][s]
        avg = r["tab_avg_scoring_ppp"] + pen * r["tab_tov_rate"]
        n, E_ = r["scoring_plays"], r["expected_plays"]
        x = {"name": name, "plays": n, "exp": E_, "team": (1 - sh) * (n - E_), "him": sh * (n - E_), "avg": avg,
             "share": sh, "pts": r["pts"], "tovs": r["scoring_tovs"], "rto": 0.0, "sq": r["sq_adj"]}
        fr = S["pt1b"][s]
        x["opp_base"] = (n - x["him"]) * r["tab_avg_scoring_ppp"] + x["him"] * ob["OB_AVG_PPP"]
        x["k"] = _opp_k(S, fr, fr["scoring_plays"], pid)
        x["opp"] = x["opp_base"] * (x["k"] - 1)
        x["val"] = r["tab_avg_scoring_ppp"] * x["k"] + pen * r["tab_tov_rate"]      # = avg in the regular season
        x["ob_val"] = ob["OB_AVG_PPP"] * x["k"] + pen * ob["OB_TOV_RATE"]         # = OB_NET_PPP there
        if S["playoffs"]:
            x["rs"] = S["rs_avg"][s]
            x["gen"] = r["tab_avg_scoring_ppp"] * x["k"] / (x["rs"] * F["opp_f"])
        x["net"] = x["pts"] + pen * x["tovs"]
        x["baseline"] = (x["exp"] + x["team"]) * x["val"] + x["him"] * x["ob_val"] + x["sq"]
        x["rpc"] = x["net"] - x["baseline"]
        rows.append(x)
        for k in tot:
            tot[k] += x[k]
    # Connective passing: an off-ball play type, his padded passing points against the league's connective average
    # (a player with no connective plays can still have a volume part for the ones he didn't make)
    c = p if p is not None and (p["est_cn_pm_plays"] > 0 or abs(p["cn_playmaking_pab"]) > 0) else None
    if c is not None:
        sh = cfg["VOLUME_SHARE"]["connective"]
        n, E_ = c["est_cn_pm_plays"], c["cn_expected_plays"]
        x = {"name": "Connective passing", "plays": n, "exp": E_, "team": (1 - sh) * (n - E_), "him": sh * (n - E_),
             "share": sh, "pts": c["cn_padded_pppa"] * n, "tovs": c["cn_playmaking_tovs"],
             "rto": c["cn_receiver_tovs"], "sq": 0.0,
             "adj": c["cn_padding_adj"], "connective": True}
        x["avg"] = c["cn_lg_avg_ppp"] + pen * c["cn_lg_tov_rate"]
        x["opp_base"] = (n - x["him"]) * c["cn_lg_avg_ppp"] + x["him"] * ob["OB_AVG_PPP"]
        x["k"] = _opp_k(S, S["pt3b"], S["pt3b"]["est_cn_pm_plays"], pid)
        x["opp"] = x["opp_base"] * (x["k"] - 1)
        x["val"] = c["cn_lg_avg_ppp"] * x["k"] + pen * c["cn_lg_tov_rate"]
        x["ob_val"] = ob["OB_AVG_PPP"] * x["k"] + pen * ob["OB_TOV_RATE"]
        if S["playoffs"]:
            x["rs"] = S["rs_avg"]["connective"]
            x["gen"] = c["cn_lg_avg_ppp"] * x["k"] / (x["rs"] * F["opp_f"])
        x["net"] = x["pts"] + pen * (x["tovs"] + x["rto"])
        x["baseline"] = (x["exp"] + x["team"]) * x["val"] + x["him"] * x["ob_val"] + x["adj"]
        x["rpc"] = x["net"] - x["baseline"]
        rows.append(x)
        for k in tot:
            tot[k] += x[k]
    F["off"] = {"rows": rows, **tot}
    cn_rpc = sum(r["rpc"] for r in rows if r.get("connective"))

    # Transition
    t = _row(S["pt4"], pid)
    tr = {"has": t is not None}
    if t is not None:
        avg = t["lg_tr_avg_ppp"] + pen * t["lg_tr_tov_rate"]
        n, E_ = t["total_plays"], t["expected_plays"]
        sh = cfg["VOLUME_SHARE"]["transition"]
        tr.update(sc_plays=t["scoring_plays"], sc_tovs=t["scoring_tovs"], sc_pts=t["pts"],
                  pm_plays=t["playmaking_plays"], pm_bad=t["playmaking_tovs"],
                  pm_rto=t["receiver_tovs"], pm_pts=t["playmaking_pts"],
                  pm_padded=t["playmaking_pts_padded"], pm_rate=t["tr_padded_pppa"], plays=n, exp=E_, avg=avg,
                  share=sh, team=(1 - sh) * (n - E_), him=sh * (n - E_), sq=t["sq_adj"], pm_adj=t["padding_adj"])
        all_pm = S["pt4"]["playmaking_plays"]
        tr["pm_adj_rate"] = S["pt4"]["padding_adj"].sum() / all_pm.sum() if all_pm.sum() > 0 else 0.0
        tr["pm_actual_rate"] = tr["pm_pts"] / tr["pm_plays"] if tr["pm_plays"] > 0 else 0.0
        tr["sc_net"] = tr["sc_pts"] + pen * tr["sc_tovs"]
        tr["pm_net"] = tr["pm_padded"] + pen * (tr["pm_bad"] + tr["pm_rto"])
        tr["net"] = tr["sc_net"] + tr["pm_net"]
        tr["opp_base"] = (n - tr["him"]) * t["lg_tr_avg_ppp"] + tr["him"] * ob["OB_AVG_PPP"]
        tr["k"] = _opp_k(S, S["pt4"], S["pt4"]["total_plays"], pid)
        tr["opp"] = tr["opp_base"] * (tr["k"] - 1)
        tr["val"] = t["lg_tr_avg_ppp"] * tr["k"] + pen * t["lg_tr_tov_rate"]
        tr["ob_val"] = ob["OB_AVG_PPP"] * tr["k"] + pen * ob["OB_TOV_RATE"]
        if S["playoffs"]:
            tr["rs"] = S["rs_avg"]["transition"]
            tr["gen"] = t["lg_tr_avg_ppp"] * tr["k"] / (tr["rs"] * F["opp_f"])
        tr["baseline"] = (n - tr["him"]) * tr["val"] + tr["him"] * tr["ob_val"] + tr["sq"] + tr["pm_adj"]
        tr["rpc"] = tr["net"] - tr["baseline"]
        scs = tr["sc_plays"] / n if n > 0 else 1.0
        base_no_sq = tr["baseline"] - tr["sq"] - tr["pm_adj"]
        tr["sc_rpc"] = tr["sc_net"] - (base_no_sq * scs + tr["sq"])
        tr["pm_rpc"] = tr["pm_net"] - (base_no_sq * (1 - scs) + tr["pm_adj"])
    else:
        tr.update(plays=0.0, rpc=0.0, sc_rpc=0.0, pm_rpc=0.0, sc_plays=0.0, pm_plays=0.0, opp=0.0, opp_base=0.0)
    F["tr"] = tr

    # Total
    tot_rpc = o["rpc"] + F["off"]["rpc"] + tr["rpc"]
    tot_plays = o["plays"] + F["off"]["plays"] + tr["plays"]
    F["total"] = {"rpc": tot_rpc, "plays": tot_plays,
                  "usage": tot_plays / P if P > 0 else np.nan,
                  "rortg": 100 * tot_rpc / tot_plays if tot_plays >= bs.MIN_PLAYS_RORTG - 1e-6 else np.nan,
                  "sc_rpc": o["sc_rpc"] + F["off"]["rpc"] - cn_rpc + tr["sc_rpc"],
                  "pm_rpc": o["pm_rpc"] + cn_rpc + tr["pm_rpc"]}
    # Exactly MIN_PLAYS_RORTG plays: whether the pipeline's sum lands just under or over 5 is down to rounding; follow the CSV
    if abs(tot_plays - bs.MIN_PLAYS_RORTG) < 1e-6 and pd.isna(row.get("Total rORTG")):
        F["total"]["rortg"] = np.nan
    return F


CHECKS = [  # (season CSV column, figure, scale)
    ("Total rPC/g", lambda F: F["total"]["rpc"] / F["games"], 1),
    ("On-ball rPC/g", lambda F: F["ob"]["rpc"] / F["games"], 1),
    ("Off-ball rPC/g", lambda F: F["off"]["rpc"] / F["games"], 1),
    ("Transition rPC/g", lambda F: F["tr"]["rpc"] / F["games"], 1),
    ("Scoring rPC/g", lambda F: F["total"]["sc_rpc"] / F["games"], 1),
    ("Playmaking rPC/g", lambda F: F["total"]["pm_rpc"] / F["games"], 1),
    ("Total Plays/g", lambda F: F["total"]["plays"] / F["games"], 1),
    ("Total creation usage", lambda F: F["total"]["usage"], 100),
    ("Total rORTG", lambda F: F["total"]["rortg"], 1),
]


def check_figures(F: dict, tol: float = 1e-6) -> list[str]:
    """Columns where the report's figures differ from the season CSV row (blank there counts as 0 rPC)."""
    bad = []
    for col, fn, scale in CHECKS:
        want = F["csv"].get(col)
        got = fn(F) * scale
        if pd.isna(want):
            if col.endswith("rPC/g") and abs(got) <= tol:
                continue
            if col in ("Total rORTG", "Total creation usage") and pd.isna(got):
                continue
            if pd.isna(got):
                continue
            bad.append(f"{col}: report {got:.4f}, season CSV blank")
        elif pd.isna(got) or abs(got - float(want)) > tol * max(1.0, abs(float(want))):
            bad.append(f"{col}: report {got:.4f}, season CSV {float(want):.4f}")
    return bad


# ── Wording ──────────────────────────────────────────────────────────────────────────────────────────

def n0(x):
    return f"{x:,.0f}"


def n1(x):
    return f"{x:,.1f}".replace("-", "−") if round(x, 1) != 0 else "0.0"


def n3(x):
    return f"{x:.3f}"


def sgn(x, d=1):
    s = f"{abs(x):,.{d}f}"
    return ("+" if x >= 0 else "−") + s if round(abs(x), d) > 0 else f"{0:.{d}f}"


def pct(x):
    return f"{100 * x:.1f}%"


def paragraphs(F: dict) -> list[tuple[str, str]]:
    """(heading, HTML) pairs, in order."""
    out = []
    g, pen = F["games"], abs(F["pen"])
    sc, pm, o, off, tr = F["ob_sc"], F["pm"], F["ob"], F["off"], F["tr"]
    per_g = lambda x: f"{sgn(x / g, 2)} per game"
    po = F["playoffs"]
    L = "playoff" if po else "league"                      # "the playoff average for on-ball plays"
    LP = "all playoff" if po else "the league's"           # "padded, all playoff half-court passing"
    LZ = "all playoff players" if po else "the league"     # "makes all playoff players add up to zero"
    # Playoffs: an average in two steps, from the regular season's (docs/playoffs_plan.md)
    two_step = lambda x, what: (f"we start from the regular season's average for {what}, {n3(x['rs'])} points per "
                                f"play, × {F['opp_f']:.3f} for his opponents × {x['gen']:.3f} for the playoffs in "
                                f"general = {n3(x['rs'] * F['opp_f'] * x['gen'])}")

    # Header
    pos = F["position"]
    pos_txt = (f"{pos:.1f} on the position scale (1 = point guard, 5 = center)" if pd.notna(pos)
               else "no position on record")
    head = (f"{html.escape(str(F['team']))}, {n0(g)} games, {n0(F['poss'])} possessions, {pos_txt}. ")
    es = F["est_share"]
    if es > EST_THRESHOLD:
        head += (f"<b>NBA.com didn't list {es:.0f}% of his play-type plays</b> (for example a stint with another team, "
                 f"or rows it dropped), so we estimated them from his box score and his team's totals. Treat the "
                 f"split between play types with some care.")
    elif es > 0:
        head += f"NBA.com's play-type data covers nearly all his plays: we estimated {es:.1f}%."
    else:
        head += "NBA.com's play-type data covers all his plays: we didn't need to estimate any."
    out.append(("", head))
    if po:
        out.append(("Playoff adjustments", opponents_text(F)))

    # On-ball scoring
    if o["plays"] <= 0 and not o["has_vol"]:
        out.append(("On ball", "He had no on-ball plays."))
    else:
        out.append(("On-ball scoring",
                    f"He had {n0(sc['plays'])} plays where he attempted to score on ball (including {n0(sc['tovs'])} "
                    f"turnovers), resulting in {n0(sc['pts'])} points. We charge turnovers {pen:.2f} points each because "
                    f"they eliminate the expected value of an offensive rebound. Doing that leaves {n0(sc['net'])} net "
                    f"points for scoring."))

        # On-ball playmaking
        if pm["plays"] <= 0:
            out.append(("On-ball playmaking", "He had no passing plays."))
        else:
            if F["xfg"]:
                pad = (f"we pad it with {n0(pm['pad'])} passes at {pm['target']:.3f} per potential assist, our estimate of "
                       f"the shot quality his passes created")
                if po:
                    pad += ", starting from his regular season"
            elif po:
                start = (f"his regular-season rate after padding ({pm['rs_rate']:.3f})" if pd.notna(pm["rs_rate"])
                         else f"the regular season's league average ({pm['rs_lg']:.3f}), as he had no regular-season passes")
                pad = (f"we pad it with {n0(pm['pad'])} passes at {pm['target']:.3f} per potential assist: {start} "
                       f"× {F['opp_f']:.3f} for his opponents × {pm['gen']:.3f} for the playoffs in general")
            else:
                pad = (f"we pad it with {n0(pm['pad'])} passes at the league average of {pm['target']:.3f} per "
                       f"potential assist")
            out.append(("On-ball playmaking",
                        f"On {n0(pm['passes'])} plays he passed to a teammate who shot or got free throws within one "
                        f"dribble. Those passes led to {n0(pm['pts'])} points, or {n3(pm['actual'])} per potential assist. "
                        f"To account for his teammates' shooting, {pad}. That gives {n3(pm['padded_rate'])} per pass, and "
                        f"{n0(pm['padded_pts'])} points. Adding his {n0(pm['bad'])} bad passes, and the "
                        f"{n0(pm['rto'])} passes we expect his receivers to have turned over instead of shooting (at the "
                        f"league's rate), makes {n0(pm['plays'])} passing plays. {n0(pm['hc_plays'])} of those plays, worth {n0(pm['hc_padded'])} points, were passes "
                        f"out of his own isolations, pick-and-rolls and post-ups (on-ball passing); "
                        f"{n0(pm['cn_plays'])} were other half-court passes (connective passing, counted off ball), and the "
                        f"rest came in transition. His {n0(pm['hc_plays'])} on-ball passing plays include "
                        f"{n0(pm['hc_bad'])} bad passes and {n0(pm['hc_rto'])} expected receiver turnovers. After the "
                        f"turnover charge on both, that leaves "
                        f"{n0(pm['hc_net'])} net points."))

        # On-ball combined
        ppp = o["net"] / o["plays"] if o["plays"] > 0 else 0.0
        t = (f"In total, he had {n0(o['net'])} net points on {n0(o['plays'])} plays ({n3(ppp)} per play). ")
        d = o["val"] - F["obn"]       # playoffs: the weakest options move with his on-ball average
        if po:
            ob_name = "his on-ball average"
            t += ("For his on-ball average, " + two_step(o, "on-ball plays") + f", or {n3(o['val'])} net after the "
                  f"turnover charge on the playoffs' {F['ob_tov']:.3f} turnovers per play. ")
        else:
            ob_name = "the league average for on-ball plays"
        if not o["has_vol"]:
            t += (f"We have no possessions for him, so we judge every play against {ob_name} "
                  f"({n3(o['val'])}). ")
        else:
            t += (f"That comes to {o['n75']:.1f} plays per 75 possessions. We'd expect a player with an equal share of "
                  f"on-ball plays to have {o['E75']:.1f} per 75, or {n0(o['exp'])} total in his minutes. ")
            if o["him"] >= 0:
                t += (f"To set the baseline, for the first {n0(o['exp'])} plays we use {ob_name} "
                      f"({n3(o['val'])} per play). We do the same for the next {n0(o['team'])} of his on-ball plays, "
                      f"the extra volume we attribute to his team environment. For the remaining {n0(o['him'])}, we "
                      f"estimate he took plays from his team's weakest options, worth from {n3(o['v_lo'] + d)} rising to "
                      f"{n3(o['v_hi'] + d)}, an average of {n3(o['v_avg'] + d)}. ")
            else:
                lost = F["obn"] - o["v_avg"]
                t += (f"He had {n0(-o['team'] - o['him'])} fewer. To set the baseline, we value the plays he had at "
                      f"{ob_name} ({n3(o['val'])} per play). We attribute {n0(-o['team'])} of the "
                      f"missing plays to his team environment and add nothing for them. His teammates took the other "
                      f"{n0(-o['him'])} in his place, with plays worth an average of {n3(o['v_avg'] + d)}. On each, the team "
                      f"lost {n3(lost)} ({n3(o['val'])} − {n3(o['v_avg'] + d)}), which adds {n0(-o['him'] * lost)} to his "
                      f"baseline. ")
        adds = []
        if o["has_vol"]:
            adds.append(f"a small adjustment that makes {LZ} add up to zero ({sgn(-o['adj'])})")
        if F["xfg"] and abs(sc["sq"]) >= 0.05:
            adds.append(f"{sgn(sc['sq'])} for the shot quality his passers set up")
        if abs(pm["hc_adj"]) >= 0.05:
            adds.append(f"{sgn(pm['hc_adj'])} for padding (padded, {LP} on-ball passing comes to "
                        f"{abs(pm['hc_adj_rate']):.4f} points per play {'more' if pm['hc_adj_rate'] >= 0 else 'less'} "
                        f"than its actual points, so we add that much for each of his {n0(pm['hc_plays'])} passing plays)")
        bppp = o["baseline"] / o["plays"] if o["plays"] > 0 else 0.0
        joined = adds[0] if len(adds) == 1 else ", ".join(adds[:-1]) + " and " + adds[-1] if adds else ""
        t += ("After " + joined + ", the baseline" if adds else "The baseline")
        t += (f" is {n0(o['baseline'])} points, or {n3(bppp)} per play. {n0(o['net'])} − "
              f"{n0(o['baseline'])} = <b>{sgn(o['rpc'])} relative points created, or {per_g(o['rpc'])}.</b>")
        out.append(("On-ball combined", t))

    # Off ball
    if not off["rows"]:
        out.append(("Off ball", "He had no off-ball plays."))
    else:
        ppp = off["net"] / off["plays"] if off["plays"] > 0 else 0.0
        bppp = off["baseline"] / off["plays"] if off["plays"] > 0 else 0.0
        lo = min(off["rows"], key=lambda r: r["share"])
        hi = max(off["rows"], key=lambda r: r["share"])
        rto = (f" and {n0(off['rto'])} passes we expect his receivers to have turned over" if off["rto"] > 0 else "")
        t = (f"He had {n0(off['plays'])} off-ball plays (including {n0(off['tovs'])} turnovers{rto}), for {n0(off['pts'])} "
             f"points. After the turnover charge, that leaves {n0(off['net'])} net points ({n3(ppp)} per play). For each ")
        t += (f"play type, we expect a number of plays for his role. We value those, and the share of any extra plays we "
             f"put down to his team environment, at the play type's {L} average. We value the rest of his extra "
             f"plays at the {L} average for on-ball plays ({n3(F['obn'])}), because those are the plays he "
             f"replaced. " if not po else
             f"play type, we expect a number of plays for his role. We value those, and the share of any extra plays we "
             f"put down to his team environment, at the play type's average: the regular season's, × {F['opp_f']:.3f} "
             f"for his opponents × a factor for the playoffs in general, plus the turnover charge. We value the rest "
             f"of his extra plays at the on-ball average, adjusted the same way for the play type, because those are "
             f"the plays he replaced. ")
        t += (f"That share runs from {lo['share']:.0%} for {lo['name'].lower()} to {hi['share']:.0%} for "
             f"{hi['name'].lower()}. ")
        if F["xfg"] and abs(off["sq"]) >= 0.05:
            t += f"We also add {sgn(off['sq'])} for the shot quality his passers set up. "
        cn = [r for r in off["rows"] if r.get("connective")]
        if cn and abs(cn[0]["adj"]) >= 0.05:
            t += (f"His connective passing counts his padded passing points, and its baseline takes back padding's net "
                  f"gain across {LZ} ({sgn(cn[0]['adj'])}). ")
        t += (f"The baseline comes to {n0(off['baseline'])} points, or {n3(bppp)} per play. {n0(off['net'])} − "
              f"{n0(off['baseline'])} = <b>{sgn(off['rpc'])}, or {per_g(off['rpc'])}.</b>")
        out.append(("Off ball", t + "\n" + offball_table(F)))

    # Transition
    if not tr["has"] or tr["plays"] <= 0:
        out.append(("Transition", "He had no transition plays."))
    else:
        out.append(("Transition scoring",
                    f"He had {n0(tr['sc_plays'])} plays where he attempted to score in transition (including "
                    f"{n0(tr['sc_tovs'])} turnovers), for {n0(tr['sc_pts'])} points. After the turnover charge, that "
                    f"leaves {n0(tr['sc_net'])} net points."))
        if tr["pm_plays"] > 0:
            out.append(("Transition playmaking",
                        f"We estimate {n0(tr['pm_plays'])} of his passing plays came in transition (including "
                        f"{n0(tr['pm_bad'])} bad pass{'' if n0(tr['pm_bad']) == '1' else 'es'} and {n0(tr['pm_rto'])} "
                        f"expected receiver turnovers). His passes there led to {n0(tr['pm_pts'])} points, or "
                        f"{n3(tr['pm_actual_rate'])} per play. With the same padding as his on-ball passing, that's "
                        f"{n3(tr['pm_rate'])} per play, or {n0(tr['pm_padded'])} points. After the turnover charge, that "
                        f"leaves {n0(tr['pm_net'])} net points."))
        ppp = tr["net"] / tr["plays"]
        t = (f"In total, he had {n0(tr['net'])} net points on {n0(tr['plays'])} plays ({n3(ppp)} per play). ")
        no_pos = "" if pd.notna(F["position"]) else " (we have no position for him, so we expect league-average volume)"
        if po:
            t += ("For his transition average, " + two_step(tr, "transition plays") + f", or {n3(tr['val'])} net "
                  f"after the turnover charge. His on-ball value, adjusted the same way, is {n3(tr['ob_val'])}. ")
            tr_name, ob_name = "his transition average", "his on-ball value"
        else:
            tr_name, ob_name = "the league average for transition plays", "the league average for on-ball plays"
        if tr["him"] < 0:
            lost = tr["val"] - tr["ob_val"]
            t += (f"We'd expect a player in his role to have {n0(tr['exp'])} transition plays{no_pos}, so he had "
                  f"{n0(tr['exp'] - tr['plays'])} fewer. We value the plays he had at {tr_name} "
                  f"({n3(tr['val'])} per play), which comes to {n0(tr['plays'] * tr['val'])} points. We put "
                  f"{n0(-tr['team'])} of the missing plays down to his team environment and add nothing for them. On "
                  f"each of the other {n0(-tr['him'])}, his team ran an on-ball play instead and lost {n3(lost)} points "
                  f"({n3(tr['val'])} − {n3(tr['ob_val'])}), which adds {n0(-tr['him'] * lost)} points to the baseline. ")
        else:
            t += (f"We'd expect a player in his role to have {n0(tr['exp'])} transition plays{no_pos}, so he had "
                  f"{n0(tr['plays'] - tr['exp'])} more. We value the expected plays, and the {n0(tr['team'])} extra "
                  f"{'one' if n0(tr['team']) == '1' else 'ones'} we put down to his team environment, at {tr_name} "
                  f"({n3(tr['val'])} per play). We value the other {n0(tr['him'])} at {ob_name} "
                  f"({n3(tr['ob_val'])}), because those are the plays he replaced. ")
        if F["xfg"] and abs(tr["sq"]) >= 0.05:
            t += f"We also add {sgn(tr['sq'])} for the shot quality his passers set up. "
        if abs(tr["pm_adj"]) >= 0.05:
            t += (f"Padded, {LP} transition passing comes to {abs(tr['pm_adj_rate']):.4f} points per play "
                  f"{'more' if tr['pm_adj_rate'] >= 0 else 'less'} than its actual points, so we add that much for each "
                  f"of his {n0(tr['pm_plays'])} passing plays ({sgn(tr['pm_adj'])}). ")
        t += (f"That makes the baseline {n0(tr['baseline'])} points, or {n3(tr['baseline'] / tr['plays'])} per play he "
              f"had. {n0(tr['net'])} − {n0(tr['baseline'])} = <b>{sgn(tr['rpc'])}, or {per_g(tr['rpc'])}.</b>")
        out.append(("Transition combined", t))

    # Overall
    T_ = F["total"]
    parts = [(o["rpc"], "on ball"), (off["rpc"], "off ball"), (tr["rpc"], "in transition")]
    t = (", ".join(f"{sgn(x)} {w}" for x, w in parts[:-1]) + f" and {sgn(parts[-1][0])} {parts[-1][1]} add up to "
         f"<b>{sgn(T_['rpc'])} relative points created, or {per_g(T_['rpc'])}.</b> That came on {n0(T_['plays'])} plays "
         f"({pct(T_['usage'])} creation usage), ")
    t += (f"for an rORTG of {sgn(T_['rortg'])}. " if pd.notna(T_["rortg"])
          else f"too few for an rORTG (we leave it blank under {bs.MIN_PLAYS_RORTG:.0f} plays). ")
    t += (f"Scoring accounts for {sgn(T_['sc_rpc'])} ({per_g(T_['sc_rpc'])}) and playmaking for {sgn(T_['pm_rpc'])} "
          f"({per_g(T_['pm_rpc'])}).")
    out.append(("Overall", t))
    return out


def opponents_text(F: dict) -> str:
    """Playoffs: who he played and how their defences change his baselines."""
    opps = F["opps"]
    if not opps:
        return ("We have no games against an opponent on record for him, so we treat his opponents as "
                "league-average defences.")
    first, rest = opps[0], opps[1:]
    games = [f"{first[0]} ({first[1]} game{'s' if first[1] != 1 else ''})"] + [f"{o} ({n})" for o, n in rest]
    who = games[0] if len(games) == 1 else ", ".join(games[:-1]) + " and " + games[-1]
    f = F["opp_f"]
    t = (f"He played {who}. In the regular season, those defences allowed {F['opp_drtg']:.1f} points per 100 "
         f"possessions (weighted by his minutes against each), against {F['lg_drtg']:.1f} for the league. ")
    if abs(f - 1) >= 0.0005:
        t += (f"This was {abs(100 * (f - 1)):.1f}% {'tougher' if f < 1 else 'easier'} than the league's defences, so "
              f"each baseline starts at {f:.3f} × the regular season's average. ")
    else:
        t += "This matched the league's defences, so each baseline starts at the regular season's average. "
    t += ("Then the baseline gets further adjusted by a play type specific factor that accounts for how the general "
          "playoff environment differs from the regular season (see details below).")
    return t


def offball_table(F: dict) -> str:
    off = F["off"]
    sq = F["xfg"] and any(abs(r["sq"]) >= 0.05 for r in off["rows"])
    po = F["playoffs"]
    if po:   # each play type's average in two steps from the regular season's (docs/playoffs_plan.md)
        mid = ["Regular-season PPP", "Playoff adjusted PPP", "On-ball PPP"]
        cell = lambda r: f"<td>{n3(r['rs'])}</td><td>{n3(r['val'])}</td><td>{n3(r['ob_val'])}</td>"
        blank = "<td></td>" * 3
    else:
        mid = ["League average PPP"]
        cell = lambda r: f"<td>{n3(r['val'])}</td>"
        blank = "<td></td>"
    cols = ["", "Net points", "Plays", "Expected", "Extra (credited to team)", "Extra (credited to player)"] + mid + \
           ["Baseline points", "rPC"]
    h = "<table><thead><tr>" + "".join(f"<th>{c}</th>" for c in cols) + "</tr></thead><tbody>"
    for r in off["rows"]:
        h += (f"<tr><td>{r['name']}</td><td>{n1(r['net'])}</td><td>{n1(r['plays'])}</td><td>{n1(r['exp'])}</td>"
              f"<td>{n1(r['team'])}</td><td>{n1(r['him'])}</td>" + cell(r) +
              f"<td>{n1(r['baseline'])}</td><td>{sgn(r['rpc'])}</td></tr>")
    h += (f"<tr class='tot'><td>Off ball</td><td>{n1(off['net'])}</td><td>{n1(off['plays'])}</td>"
          f"<td>{n1(off['exp'])}</td><td>{n1(off['team'])}</td><td>{n1(off['him'])}</td>" + blank +
          f"<td>{n1(off['baseline'])}</td><td>{sgn(off['rpc'])}</td></tr></tbody></table>")
    if po:
        foot = (f"Playoff adjusted PPP = regular-season PPP × {F['opp_f']:.3f} for his opponents × the play type's "
                f"factor for the playoff environment, plus the turnover charge on the play type's playoff turnover rate. "
                f"On-ball PPP is the on-ball average adjusted the same way for the play type. Baseline points = "
                f"(expected + extra credited to team) × playoff adjusted PPP + extra (credited to player) × on-ball PPP")
    else:
        foot = (f"Baseline points = expected × league average PPP + extra (credited to team) × league average PPP + "
                f"extra (credited to player) × on-ball PPP ({n3(F['obn'])})")
    foot += " + shot quality his passers set up." if sq else "."
    return h + f"<p class='foot'>{foot}</p>"


CSS = """
@page { size: letter; margin: 0.5in; }
body { font-family: Georgia, 'Times New Roman', serif; font-size: 10pt; line-height: 1.35; color: #111;
       max-width: 7.5in; margin: 0.3in auto; }
h1 { font-size: 14pt; margin: 0 0 4pt 0; }
p { margin: 0 0 6pt 0; }
table { border-collapse: collapse; font-size: 8.5pt; margin: 4pt 0 2pt 0; width: 100%; }
th, td { border-bottom: 1px solid #ccc; padding: 1.5pt 4pt; text-align: right; }
th:first-child, td:first-child { text-align: left; }
th { font-weight: bold; vertical-align: bottom; }
tr.tot td { font-weight: bold; border-top: 1px solid #333; }
.foot { font-size: 8pt; font-style: italic; margin-top: 2pt; }
.warn { border: 1px solid #b00; color: #b00; padding: 4pt; margin-bottom: 6pt; }
.check { font-size: 8pt; color: #555; }
"""


def render(F: dict, problems: list[str]) -> str:
    paras = paragraphs(F)
    body = f"<h1>{html.escape(F['player'])}, {F['season']} {'playoffs' if F['playoffs'] else 'regular season'}</h1>"
    if problems:
        body += ("<div class='warn'><b>These figures don't match the season CSV</b> (the staging or code may have "
                 "changed since the CSV was built): " + html.escape("; ".join(problems)) + "</div>")
    for head, txt in paras:
        if "\n" in txt:
            txt, extra = txt.split("\n", 1)
        else:
            extra = ""
        body += f"<p>{'<b>' + head + '.</b> ' if head else ''}{txt}</p>{extra}"
    if not problems:
        body += "<p class='check'>The figures match the season CSV.</p>"
    return (f"<!DOCTYPE html><html><head><meta charset='utf-8'><title>{html.escape(F['player'])} {F['season']}"
            f"{' playoffs' if F['playoffs'] else ''}</title><style>{CSS}</style></head><body>{body}</body></html>")


def write_report(S: dict, player: str, out_dir: str, open_it: bool = True) -> str:
    F = player_figures(S, player)
    doc = render(F, check_figures(F))
    os.makedirs(out_dir, exist_ok=True)
    safe = "".join(c for c in player if c not in '<>:"/\\|?*')
    path = os.path.join(out_dir, f"{safe} {S['season']}{' playoffs' if S['playoffs'] else ''}.html")
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(doc)
    os.replace(tmp, path)
    if open_it:
        webbrowser.open("file:///" + path.replace("\\", "/"))
    return path


# ── Window ───────────────────────────────────────────────────────────────────────────────────────────

def run_window(data_root: str, out_dir: str) -> None:
    import tkinter as tk
    from tkinter import messagebox, ttk

    cache: dict[tuple[str, str], dict] = {}
    root = tk.Tk()
    root.title("BUCKETS player explainer")
    root.resizable(False, False)
    frm = ttk.Frame(root, padding=12)
    frm.grid()

    ttk.Label(frm, text="Season type").grid(row=0, column=0, sticky="w")
    type_cb = ttk.Combobox(frm, values=list(SEASON_TYPES), state="readonly", width=16)
    type_cb.grid(row=0, column=1, sticky="w", pady=2)
    type_cb.set("Regular Season")
    ttk.Label(frm, text="Season").grid(row=1, column=0, sticky="w")
    season_cb = ttk.Combobox(frm, state="readonly", width=12)
    season_cb.grid(row=1, column=1, sticky="w", pady=2)
    ttk.Label(frm, text="Player").grid(row=2, column=0, sticky="w")
    player_cb = ttk.Combobox(frm, width=30)
    player_cb.grid(row=2, column=1, sticky="w", pady=2)
    status = ttk.Label(frm, text="Type to filter the player list.", foreground="#555")
    status.grid(row=4, column=0, columnspan=2, sticky="w", pady=(6, 0))
    players: list[str] = []

    def on_type(_=None):
        seasons = list_seasons(data_root, type_cb.get())
        season_cb["values"] = seasons
        if season_cb.get() not in seasons:
            season_cb.set(seasons[-1] if seasons else "")
        on_season()

    def on_season(_=None):
        nonlocal players
        players = list_players(data_root, season_cb.get(), type_cb.get()) if season_cb.get() else []
        player_cb["values"] = players
        if player_cb.get() not in players:
            player_cb.set("")

    def on_filter(_=None):
        q = player_cb.get().lower()
        player_cb["values"] = [p for p in players if q in p.lower()] if q else players

    def make(_=None):
        stype, season, player = type_cb.get(), season_cb.get(), player_cb.get()
        if player not in players:
            messagebox.showinfo("Player explainer", "Pick a season and a player from the lists.")
            return
        status.config(text=f"Working out {season} {'playoffs' if stype == 'Playoffs' else ''}...")
        root.update_idletasks()
        try:
            if (stype, season) not in cache:
                cache[(stype, season)] = compute_season(data_root, season, stype)
            path = write_report(cache[(stype, season)], player, out_dir)
            status.config(text=f"Wrote {os.path.basename(path)}")
        except Exception as e:  # shown to the user: pythonw has no console
            status.config(text="Failed")
            messagebox.showerror("Player explainer", f"{type(e).__name__}: {e}")

    type_cb.bind("<<ComboboxSelected>>", on_type)
    season_cb.bind("<<ComboboxSelected>>", on_season)
    player_cb.bind("<KeyRelease>", on_filter)
    player_cb.bind("<Return>", make)
    ttk.Button(frm, text="Make report", command=make).grid(row=3, column=1, sticky="w", pady=(6, 0))
    on_type()
    root.mainloop()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    ap.add_argument("--season")
    ap.add_argument("--season-type", default="Regular Season", choices=list(SEASON_TYPES))
    ap.add_argument("--player")
    ap.add_argument("--data-root", default=REPO_ROOT)
    ap.add_argument("--out-dir", default=None)
    ap.add_argument("--no-open", action="store_true")
    args = ap.parse_args()
    data_root = os.path.abspath(args.data_root)
    out_dir = args.out_dir or os.path.join(os.path.dirname(data_root), "explainers")

    if args.season and args.player:
        try:
            S = compute_season(data_root, args.season, args.season_type)
            path = write_report(S, args.player, out_dir, open_it=not args.no_open)
        except (FileNotFoundError, KeyError) as e:
            print(f"[ERROR] {e}")
            return 1
        print(f"[OK]   Written: {path}")
        return 0
    if args.season or args.player:
        print("[ERROR] Give both --season and --player, or neither for the window")
        return 1
    run_window(data_root, out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
