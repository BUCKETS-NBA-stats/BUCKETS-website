"""
scripts/analysis/credit_curve_data.py

Data for step 5 of docs/2026-12-03_baseline_refinement_plan.md (fit s(v)).

Builds, for the seven in-scope play types and the three off-ball groups (GROUPS):
  seasons  one row per player-season: possessions, age, team, traded flag,
           position index, plays per play type
  stints   one row per team stint of a mid-season-traded player (from the
           per-team NBA.com play-type rows and Basketball-Reference per-team rows)
  pairs    one row per (pair, play type):
             group "stay"  consecutive seasons, same team, no mid-season trade either year
             group "move"  consecutive seasons, different team, no mid-season trade either year
             group "insea" consecutive stints of one season, both >= STINT_MIN_MP minutes
           with y (volume / league rate), e (position-expected y) and x = y - e for both periods.

Volume = scoring plays per 100 offensive possessions (phase 1a formula). Transition
also uses scoring plays here (phase 2 formula), because transition playmaking plays
can't be split by stint.

Expected y = possession-weighted cubic of y on position index (as in step 3), fit on
player-seasons with Poss >= POSS_MIN, clipped at EXP_FLOOR.

Run directly to build and cache: scripts/analysis/credit_curve_cache/*.parquet
Analysis only. Does NOT modify the pipeline.
"""

import os
import sys

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.calculate.build_season as bs

CACHE_DIR = os.path.join(os.path.dirname(__file__), "credit_curve_cache")
SEASONS = [
    "2013-14", "2014-15", "2015-16", "2016-17", "2017-18", "2018-19", "2019-20",
    "2020-21", "2021-22", "2022-23", "2023-24", "2024-25", "2025-26",
]
POSS_MIN = 600
STINT_MIN_MP = 300
EXP_FLOOR = 0.05
MISSING_MIN_EXPECTED = 20   # missing row with this many expected plays or more = unknown, not zero
DEGREE = 3

# slug -> (label, raw NBA.com PLAY_TYPE)
PLAYTYPES = {
    "spotup":     ("Spot-Up", "Spotup"),
    "offscreen":  ("Off-Screen", "OffScreen"),
    "handoff":    ("Handoff", "Handoff"),
    "prrollman":  ("Roll and Pop", "PRRollman"),
    "cut":        ("Open Rim (cut)", "Cut"),
    "offrebound": ("Putbacks", "OffRebound"),
    "transition": ("Transition", "Transition"),
}
KEYS = list(PLAYTYPES)
# Off-ball groups as build_season.py groups them (_PARTNER_SLUGS, _SPACE_SLUGS, _CRASH_SLUGS);
# group volume = sum of the members' scoring plays. Transition stays on its own.
GROUPS = {"space": ["spotup", "offscreen"], "partner": ["prrollman", "handoff"], "crash": ["cut", "offrebound"]}
GROUP_LABELS = {"space": "Space (spot-up + off-screen)", "partner": "Partner (roll/pop + handoff)",
                "crash": "Crash (cut + putbacks)"}
ALL_KEYS = KEYS + list(GROUPS)
LABELS = {**{k: v[0] for k, v in PLAYTYPES.items()}, **GROUP_LABELS}


def add_groups(df: pd.DataFrame) -> pd.DataFrame:
    for g, members in GROUPS.items():
        df[f"plays_{g}"] = sum(df[f"plays_{m}"] for m in members)
    return df
BBREF_TO_NBA = {"BRK": "BKN", "CHO": "CHA", "PHO": "PHX", "NOH": "NOP", "NJN": "BKN", "CHH": "CHA"}


def _raw(season: str, name: str) -> str:
    return os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", name)


def _scoring_plays(poss, tov_pct, share):
    tov_total = (tov_pct * poss).round(0)
    scoring_tovs = (tov_total * share).round(0)
    return poss - tov_total + scoring_tovs


def load_season(season: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    stg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season}__regular.parquet"))
    stg = bs.compute_scoring_share_of_tov(stg)
    # Possessions he used (box score) and possessions NBA.com recorded in the 11 play types; the
    # difference is the room in his data for a missing play-type row
    pt_cols = [c for c in stg.columns if c.startswith("nba_pt_") and c.endswith("__POSS")]
    stg["used"] = stg["nba_trad__FGA"] + 0.44 * stg["nba_trad__FTA"] + stg["nba_trad__TOV"]
    stg["unrecorded"] = stg["used"] - stg[pt_cols].sum(axis=1)
    base = (stg[["PLAYER_ID", "Player", "pbp__OffPoss", "nba_trad__AGE", "nba_trad__MIN", "ScoringShareOfTOV",
                 "used", "unrecorded"]]
            .dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
            .rename(columns={"pbp__OffPoss": "poss", "nba_trad__AGE": "age", "nba_trad__MIN": "min"}))
    base["PLAYER_ID"] = base["PLAYER_ID"].astype("int64")
    # NBA.com omits some players from every play type; their zeros are missing data, not zero volume
    has = stg[["PLAYER_ID"]].assign(has_pt=stg[pt_cols].notna().any(axis=1)).dropna(subset=["PLAYER_ID"])
    has["PLAYER_ID"] = has["PLAYER_ID"].astype("int64")
    base = base.merge(has.groupby("PLAYER_ID", as_index=False)["has_pt"].max(), on="PLAYER_ID", how="left")
    base["has_pt"] = base["has_pt"].fillna(False).astype(bool)
    for k in KEYS:
        if k == "transition":
            pt, _ = bs.phase2_transition(stg, {"CTG_HC_PPP": 1.0})
        else:
            pt = bs.phase1a_playtype(stg, k)
        v = pt[["PLAYER_ID", "scoring_plays"]].rename(columns={"scoring_plays": f"plays_{k}"})
        v["PLAYER_ID"] = v["PLAYER_ID"].astype("int64")
        base = base.merge(v, on="PLAYER_ID", how="left")
    for k in KEYS:
        base[f"miss_{k}"] = base[f"plays_{k}"].isna()
    base[[f"plays_{k}" for k in KEYS]] = base[[f"plays_{k}" for k in KEYS]].fillna(0.0)
    base = add_groups(base)

    trad = pd.read_parquet(_raw(season, "nba_traditional_totals.parquet"), columns=["PLAYER_ID", "TEAM_ID"])
    trad["PLAYER_ID"] = trad["PLAYER_ID"].astype("int64")
    base = base.merge(trad.drop_duplicates("PLAYER_ID"), on="PLAYER_ID", how="left")

    pos = pd.read_parquet(_raw(season, "bbref_positions.parquet"))
    pos = pos[pos["PLAYER_ID"].notna()].copy()
    pos["PLAYER_ID"] = pos["PLAYER_ID"].astype("int64")
    tot = pos[pos["is_total"]][["PLAYER_ID", "position_index", "n_team_rows", "mp"]].rename(columns={"mp": "mp_total"})
    base = base.merge(tot, on="PLAYER_ID", how="left")
    base["traded"] = base["n_team_rows"].fillna(1) > 1
    base["season"] = season

    # ── Stints of traded players ──────────────────────────────────────────────
    raw = pd.read_parquet(_raw(season, "nba_playtypes.parquet"))
    raw["PLAYER_ID"] = raw["PLAYER_ID"].astype("int64")
    tr = pos[(~pos["is_total"]) & (pos["n_team_rows"] > 1)].copy()
    tr["stint_no"] = tr.groupby("PLAYER_ID").cumcount() + 1  # Basketball-Reference lists stints in order
    tr["team"] = tr["bbref_team"].replace(BBREF_TO_NBA)
    tr = tr.merge(base[["PLAYER_ID", "poss", "age", "ScoringShareOfTOV", "mp_total", "used"]], on="PLAYER_ID", how="inner")
    tr["poss"] = tr["poss"] * tr["mp"] / tr["mp_total"]
    tr["used"] = tr["used"] * tr["mp"] / tr["mp_total"]   # box score is season totals only: split by minutes
    rec = raw.groupby(["PLAYER_ID", "TEAM_ABBREVIATION"], as_index=False)["POSS"].sum()
    rec = rec.rename(columns={"TEAM_ABBREVIATION": "team", "POSS": "recorded"})
    tr = tr.merge(rec, on=["PLAYER_ID", "team"], how="left")
    tr["unrecorded"] = tr["used"] - tr["recorded"].fillna(0.0)
    any_rows = raw[["PLAYER_ID", "TEAM_ABBREVIATION"]].drop_duplicates().rename(columns={"TEAM_ABBREVIATION": "team"})
    any_rows["has_pt"] = True
    tr = tr.merge(any_rows, on=["PLAYER_ID", "team"], how="left")
    tr["has_pt"] = tr["has_pt"].fillna(False).astype(bool)
    for k in KEYS:
        r = raw[raw["PLAY_TYPE"] == PLAYTYPES[k][1]][["PLAYER_ID", "TEAM_ABBREVIATION", "POSS", "TOV_POSS_PCT"]]
        r = r.rename(columns={"TEAM_ABBREVIATION": "team"})
        m = tr[["PLAYER_ID", "team", "ScoringShareOfTOV"]].merge(r, on=["PLAYER_ID", "team"], how="left")
        tr[f"miss_{k}"] = m["POSS"].isna().to_numpy()
        tr[f"plays_{k}"] = _scoring_plays(m["POSS"], m["TOV_POSS_PCT"], m["ScoringShareOfTOV"]).fillna(0.0).to_numpy()
    tr = add_groups(tr)
    tr["season"] = season
    stints = tr[["season", "PLAYER_ID", "bbref_name", "stint_no", "team", "mp", "poss", "age", "position_index", "has_pt",
                 "unrecorded"]
                + [f"plays_{k}" for k in ALL_KEYS] + [f"miss_{k}" for k in KEYS]]
    return base, stints


def build(verbose: bool = True) -> dict:
    seasons, stints = [], []
    for s in SEASONS:
        b, st = load_season(s)
        seasons.append(b); stints.append(st)
        if verbose:
            print(f"[OK]   {s}: {len(b)} players, {st['PLAYER_ID'].nunique()} traded with {len(st)} stints")
    S = pd.concat(seasons, ignore_index=True)
    T = pd.concat(stints, ignore_index=True)

    # League rate per season (scoring plays per 100 possessions, all players)
    L = S.groupby("season").apply(
        lambda g: pd.Series({k: 100 * g[f"plays_{k}"].sum() / g["poss"].sum() for k in ALL_KEYS}), include_groups=False)
    for df in (S, T):
        for k in ALL_KEYS:
            df[f"L_{k}"] = df["season"].map(L[k])
            df[f"y_{k}"] = 100 * df[f"plays_{k}"] / df["poss"].clip(lower=1e-9) / df[f"L_{k}"]

    # Expected y from position (step-3 method, refit on this volume definition)
    q = S[(S["poss"] >= POSS_MIN) & S["position_index"].notna()]
    coefs = {}
    for k in ALL_KEYS:
        f = np.poly1d(np.polyfit(q["position_index"], q[f"y_{k}"], DEGREE, w=np.sqrt(q["poss"])))
        coefs[k] = f.coeffs.tolist()
        for df in (S, T):
            df[f"e_{k}"] = np.clip(f(df["position_index"].fillna(3.0)), EXP_FLOOR, None)
            df[f"x_{k}"] = df[f"y_{k}"] - df[f"e_{k}"]

    # Missing rows: zero plays when he really ran few (NBA.com drops rows under 10 possessions), unknown
    # when MISSING_MIN_EXPECTED or more were expected AND his unrecorded possessions could hold them
    # (probably a gap in NBA.com's data, worst in 2023-24). Unknown rows are left out of the pairs.
    for df in (S, T):
        for k in KEYS:
            exp_plays = df[f"e_{k}"] * df[f"L_{k}"] * df["poss"] / 100
            df[f"unk_{k}"] = (df[f"miss_{k}"].astype(bool) & (exp_plays >= MISSING_MIN_EXPECTED)
                              & (df["unrecorded"].fillna(0.0) >= exp_plays))
        for gname, members in GROUPS.items():
            df[f"unk_{gname}"] = df[[f"unk_{m}" for m in members]].any(axis=1)

    # ── Between-season pairs ──────────────────────────────────────────────────
    idx = {s: i for i, s in enumerate(SEASONS)}
    S["si"] = S["season"].map(idx)
    ok = S[(S["poss"] >= POSS_MIN) & S["position_index"].notna() & ~S["traded"] & S["has_pt"]]
    nxt = ok.assign(si=ok["si"] - 1)
    P = ok.merge(nxt, on=["PLAYER_ID", "si"], suffixes=("1", "2"))
    P["group"] = np.where(P["TEAM_ID1"] == P["TEAM_ID2"], "stay", "move")
    P["dt"] = 1.0
    P["name"] = P["Player1"]

    # ── In-season stint pairs ─────────────────────────────────────────────────
    Tq = T[(T["mp"] >= STINT_MIN_MP) & T["has_pt"]]
    T2 = Tq.assign(stint_no=Tq["stint_no"] - 1)
    I = Tq.merge(T2, on=["season", "PLAYER_ID", "stint_no"], suffixes=("1", "2"))
    I["group"] = "insea"
    I["dt"] = 0.0
    I["name"] = I["bbref_name1"]
    I["season1"] = I["season"]

    rows = []
    for k in ALL_KEYS:
        for src in (P, I):
            d = pd.DataFrame({
                "key": k, "group": src["group"], "PLAYER_ID": src["PLAYER_ID"], "name": src["name"],
                "season1": src["season1"], "dt": src["dt"], "age": src["age1"],
                "pos1": src["position_index1"], "pos2": src["position_index2"],
                "P1": src["poss1"], "P2": src["poss2"],
                "L1": src[f"L_{k}1"], "L2": src[f"L_{k}2"],
                "e1": src[f"e_{k}1"], "e2": src[f"e_{k}2"],
                "y1": src[f"y_{k}1"], "y2": src[f"y_{k}2"],
                "n1": src[f"plays_{k}1"], "n2": src[f"plays_{k}2"],
            })
            d = d[~(src[f"unk_{k}1"] | src[f"unk_{k}2"]).to_numpy()]
            rows.append(d)
    pairs = pd.concat(rows, ignore_index=True)
    pairs["x1"] = pairs["y1"] - pairs["e1"]
    pairs["x2"] = pairs["y2"] - pairs["e2"]

    return {"seasons": S, "stints": T, "pairs": pairs, "league": L, "exp_coefs": coefs}


def save(d: dict) -> None:
    os.makedirs(CACHE_DIR, exist_ok=True)
    for name in ("seasons", "stints", "pairs"):
        tmp = os.path.join(CACHE_DIR, f"{name}.parquet.tmp")
        d[name].to_parquet(tmp, index=False)
        os.replace(tmp, os.path.join(CACHE_DIR, f"{name}.parquet"))
    d["league"].to_parquet(os.path.join(CACHE_DIR, "league.parquet"))


def load() -> dict:
    return {n: pd.read_parquet(os.path.join(CACHE_DIR, f"{n}.parquet")) for n in ("seasons", "stints", "pairs", "league")}


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    d = build()
    save(d)
    p = d["pairs"]
    print(p[p["key"] == "spotup"].groupby("group").size().to_string())
    print(f"[OK]   Cached to {CACHE_DIR}")
