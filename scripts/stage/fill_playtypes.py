"""
scripts/stage/fill_playtypes.py

Fills every player's plays, points, shots and turnovers in all 11 play types so each player's play
types add up to his box score (docs/filling_every_cell_plan.md, Part 1). Called by
build_stage_season.py.

Steps, per season:
  1c  Games missing from NBA.com's data: each team's play-type totals and its players' listed rows
      are scaled by the team's games / its games in the play-type data (down, too, for a team whose
      games left out until NBA.com posts their tracking data are already in its play-type data).
  1b  Rows NBA.com listed on an earlier day and dropped since (nba_playtypes_last_seen.parquet)
      are kept at their last listed numbers.
  1a  For each team, a grid of players x play types holds the plays NBA.com doesn't list:
        columns: the team's play-type total minus its listed (and kept) players,
        rows:    each player's box score with the team minus his listed (and kept) rows.
      Cells start at his expected plays (his own rate per possession, padded toward the rate for
      his position) and are scaled to the rows and columns in turn until both match. A cell stays
      at 10 plays or under (NBA.com lists every player with 10 or more) unless the totals can't be
      met otherwise; the extra then goes to the cells expected furthest above 10. Shots tagged in
      the play-by-play set minimums. Plays, FGA, FGM, 3PM, points and turnovers are each their
      own grid; in a filled cell attempts stay at or below plays, points at or below 3 per play,
      and makes at or below attempts.
      The team totals hold a little less than the box score, so after the grid each player's
      remainder is spread over all his play types in proportion.
  1d  Free throws of the kinds in config FILL_FT_OUTSIDE (technicals) aren't in any play type:
      they come off each player's box-score points and free throws first.
  1g  Seasons in config FILL_SYNERGY use the old Synergy downloads (synergy_playtypes.parquet, from
      scripts/ingest/synergy_archive.py) for the rows NBA.com doesn't list:
        "full"     (2013-14 to 2022-23): every such row takes Synergy's numbers (SOURCE "synergy"); a
                   row neither one lists had no plays (SOURCE "none"). Where both list a row, NBA.com's
                   is kept unless it covers fewer games than he played (box score) and Synergy's covers more. Nothing is left to estimate
                   except each player's small remainder, spread as below.
        "to_date"  (2023-24, games through March 20, 2024): Synergy's counts are each row's minimum
                   (FLOOR_POSS), and its expected plays are Synergy's count plus his expected plays
                   after the cutoff (his rate x his possessions in the games the archive doesn't cover).
                   The grid then works as in 1a, never going below the minimums.

Each player's expected plays use only this season and earlier ones: previous seasons' filled
tables ({season}__{type}__playtypes.parquet in staging), so seasons are built in order. A playoff
year uses the same season's regular-season table instead (docs/playoffs_plan.md), so the regular
season is staged first.
"""

import os

import numpy as np
import pandas as pd

API_TO_SLUG = {
    "Isolation": "iso", "PRBallHandler": "prballhandler", "PRRollman": "prrollman",
    "Postup": "postup", "Spotup": "spotup", "Handoff": "handoff", "Cut": "cut",
    "OffScreen": "offscreen", "OffRebound": "offrebound", "Misc": "misc", "Transition": "transition",
}
PLAY_TYPES = list(API_TO_SLUG)
STATS = ["POSS", "FGA", "FGM", "FG3M", "PTS", "TOV"]
CAP = 10.0                                  # NBA.com lists every player with 10 or more plays
CUT_GROUP = ["Cut", "OffScreen", "PRRollman"]
TAGS_FROM = "2015-16"                       # running and cutting descriptions from this season on
OUT_COLS = ["PLAYER_ID", "TEAM_ID", "PLAY_TYPE", *STATS, "GP", "OFF_POSS", "EXPECTED", "SOURCE",
            "ABOVE_CAP", "FLOOR_POSS"]
FLOORS = [f"FLOOR_{s}" for s in STATS]


# ── Inputs ───────────────────────────────────────────────────────────────────

def fg3m_from_efg(df: pd.DataFrame) -> pd.Series:
    """3PM from eFG%: eFG% = (FGM + 0.5 * 3PM) / FGA, rounded to a whole make, 0 to FGM."""
    if "EFG_PCT" not in df.columns:
        return pd.Series(0.0, index=df.index)
    m = (2 * (df["EFG_PCT"] * df["FGA"] - df["FGM"])).round(0)
    return m.clip(lower=0).where(m <= df["FGM"], df["FGM"]).fillna(0.0)


def counts(df: pd.DataFrame) -> pd.DataFrame:
    """POSS, FGA, FGM, FG3M, PTS and TOV per row. Turnovers and 3PM are recovered from NBA.com's
    rounded rates, so they're rounded to whole numbers."""
    out = df.copy()
    out["FG3M"] = fg3m_from_efg(df)
    out["TOV"] = (df["TOV_POSS_PCT"] * df["POSS"]).round(0) if "TOV_POSS_PCT" in df else 0.0
    for c in STATS:
        out[c] = out[c].astype(float).fillna(0.0)
    return out


def synergy_rows(raw_dir: str) -> pd.DataFrame:
    """Synergy's rows for the 11 play types (PLAYER_ID, TEAM_ID, PLAY_TYPE, STATS, GP), from
    synergy_playtypes.parquet. Raises if the file is missing: a season in FILL_SYNERGY can't be built
    without it (run scripts/ingest/synergy_archive.py)."""
    path = os.path.join(raw_dir, "synergy_playtypes.parquet")
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path}: this season's play-type fill uses the Synergy archive; run "
                                f"scripts/ingest/synergy_archive.py --zip <archive>")
    s = pd.read_parquet(path)
    s = s[s["PLAY_TYPE"].isin(PLAY_TYPES) & s["PLAYER_ID"].notna()].copy()
    s["PLAYER_ID"] = s["PLAYER_ID"].astype("int64")
    s["TEAM_ID"] = s["TEAM_ID"].astype("int64")
    for c in STATS + ["GP"]:
        s[c] = s[c].astype(float).fillna(0.0)
    return s[["PLAYER_ID", "TEAM_ID", "PLAY_TYPE", *STATS, "GP"]]


def special_ft(path: str, kinds: list[str]) -> pd.DataFrame:
    """Made and attempted free throws of the given kinds per PLAYER_ID x TEAM_ID (zeros if no file)."""
    if not os.path.exists(path):
        print(f"[WARN] Play-type fill: no {path}; box-score free throws used as they are")
        return pd.DataFrame(columns=["PLAYER_ID", "TEAM_ID", "FTA", "FTM"])
    s = pd.read_parquet(path)
    s = s[s["kind"].isin(kinds)]
    return s.groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)[["FTA", "FTM"]].sum()


def shot_tags(path: str, season: str) -> pd.DataFrame:
    """Tagged shots per PLAYER_ID x TEAM_ID: putback (tip or putback), transition (fast-break tag,
    or running from TAGS_FROM on, not a putback), cutting (from TAGS_FROM on)."""
    cols = ["PLAYER_ID", "TEAM_ID", "putback", "transition", "cutting"]
    if not os.path.exists(path):
        return pd.DataFrame(columns=cols)
    sh = pd.read_parquet(path, columns=["shooter_id", "team_id", "sub_type", "descriptor", "qualifiers"])
    txt = (sh["descriptor"].fillna("").astype(str) + " " + sh["sub_type"].fillna("").astype(str)).str.lower()
    late = season >= TAGS_FROM
    put = txt.str.contains("tip|putback")
    fast = sh["qualifiers"].fillna("").str.contains("fastbreak") | (late & txt.str.contains("running"))
    out = pd.DataFrame({"PLAYER_ID": pd.to_numeric(sh["shooter_id"], errors="coerce"),
                        "TEAM_ID": pd.to_numeric(sh["team_id"], errors="coerce"),
                        "putback": put.astype(float), "transition": (fast & ~put).astype(float),
                        "cutting": (late & txt.str.contains("cutting") & ~put).astype(float)})
    out = out.dropna(subset=["PLAYER_ID", "TEAM_ID"]).astype({"PLAYER_ID": "int64", "TEAM_ID": "int64"})
    return out.groupby(["PLAYER_ID", "TEAM_ID"], as_index=False)[["putback", "transition", "cutting"]].sum()


def history(staging_dir: str, season: str, slug: str, n_seasons: dict, weights: tuple) -> pd.DataFrame:
    """Previous seasons' plays and possessions per PLAYER_ID x PLAY_TYPE, weighted by season (most
    recent first), using n_seasons[slug] earlier seasons for each play type. For the playoffs
    (slug "playoffs"): the same season's regular-season table, every play type."""
    if slug == "playoffs":
        p = os.path.join(staging_dir, f"{season}__regular__playtypes.parquet")
        if not os.path.exists(p):
            raise FileNotFoundError(f"{p} (stage the regular season before its playoffs)")
        h = pd.read_parquet(p, columns=["PLAYER_ID", "PLAY_TYPE", "POSS", "OFF_POSS"])
        return h.groupby(["PLAYER_ID", "PLAY_TYPE"], as_index=False)[["POSS", "OFF_POSS"]].sum()
    y = int(season[:4])
    parts = []
    for i, w in enumerate(weights, start=1):
        s = f"{y - i}-{str(y - i + 1)[-2:]}"
        p = os.path.join(staging_dir, f"{s}__{slug}__playtypes.parquet")
        if not os.path.exists(p):
            continue
        h = pd.read_parquet(p, columns=["PLAYER_ID", "PLAY_TYPE", "POSS", "OFF_POSS"])
        h = h[h["PLAY_TYPE"].map(API_TO_SLUG).map(n_seasons).fillna(0) >= i]
        h = h.groupby(["PLAYER_ID", "PLAY_TYPE"], as_index=False)[["POSS", "OFF_POSS"]].sum()
        parts.append(h.assign(POSS=h["POSS"] * w, OFF_POSS=h["OFF_POSS"] * w))
    if not parts:
        return pd.DataFrame(columns=["PLAYER_ID", "PLAY_TYPE", "POSS", "OFF_POSS"])
    return pd.concat(parts).groupby(["PLAYER_ID", "PLAY_TYPE"], as_index=False)[["POSS", "OFF_POSS"]].sum()


# ── Grid ─────────────────────────────────────────────────────────────────────

def rake(seed: np.ndarray, rows: np.ndarray, cols: np.ndarray, lo: np.ndarray, hi: np.ndarray,
         iters: int = 300, tol: float = 1e-6) -> np.ndarray:
    """Scales seed to the row and column totals in turn, keeping each cell within [lo, hi].
    Row totals are first rescaled to add up to the column totals."""
    x = np.clip(seed, lo, hi).astype(float)
    if cols.sum() <= 0:
        return np.clip(np.zeros_like(x), lo, hi)
    rows = rows * (cols.sum() / rows.sum()) if rows.sum() > 0 else np.zeros_like(rows)
    base = np.maximum(seed, 1e-9)        # every cell can take some plays if the totals need it
    x = np.clip(np.maximum(x, base), lo, hi)
    for _ in range(iters):
        for axis, target in ((1, rows), (0, cols)):
            s = x.sum(axis=axis)
            f = np.where(s > 0, target / np.where(s > 0, s, 1.0), 1.0)
            x = np.clip(x * (f[:, None] if axis == 1 else f[None, :]), lo, hi)
        if (np.abs(x.sum(axis=1) - rows).max() < tol and np.abs(x.sum(axis=0) - cols).max() < tol):
            break
    return x


def fill_plays(E: np.ndarray, free: np.ndarray, rows: np.ndarray, cols: np.ndarray,
               lo: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Plays grid: cells capped at CAP first; anything the totals can't place under the cap goes
    to the cells expected furthest above CAP (or, with none in that row, by expected plays).
    Returns (plays, plays given above CAP)."""
    seed = np.where(free, E, 0.0)
    hi = np.where(free, np.maximum(CAP, lo), 0.0)
    lo = np.where(free, lo, 0.0)
    x = rake(seed, np.clip(rows, 0, None), np.clip(cols, 0, None), lo, hi)
    tr = np.clip(rows, 0, None)
    tr = tr * (np.clip(cols, 0, None).sum() / tr.sum()) if tr.sum() > 0 else tr
    rr = np.clip(tr - x.sum(axis=1), 0, None)
    rc = np.clip(np.clip(cols, 0, None) - x.sum(axis=0), 0, None)
    extra = np.zeros_like(x)
    if rr.sum() > 0.5 and rc.sum() > 0.5:
        over = np.where(free, np.clip(E - CAP, 0, None), 0.0)
        s2 = np.where((over.sum(axis=1) > 0)[:, None], over, np.where(free, E, 0.0))
        extra = rake(s2, rr, rc, np.zeros_like(x), np.where(free, np.inf, 0.0))
    return x + extra, extra


def fill_team(cells: pd.DataFrame, row_t: pd.DataFrame, col_t: pd.DataFrame) -> pd.DataFrame:
    """
    One team's grid. cells: every player x play type (PLAYER_ID, PLAY_TYPE, free, EXPECTED, MIN_FGA,
    and STATS for listed/kept cells). row_t: per PLAYER_ID the box-score totals left for his free
    cells (STATS). col_t: per PLAY_TYPE the team's totals left for free cells (STATS).
    Returns cells with STATS filled in and ABOVE_CAP.
    """
    players = row_t.index.to_numpy()
    c = cells.set_index(["PLAYER_ID", "PLAY_TYPE"])
    grid = lambda col, fill=0.0: c[col].unstack("PLAY_TYPE").reindex(index=players, columns=PLAY_TYPES).fillna(fill).to_numpy(float)
    free = grid("free", False).astype(bool)
    E = grid("EXPECTED")
    min_fga = grid("MIN_FGA")
    fl = {s: grid(f"FLOOR_{s}") for s in STATS}     # Synergy's counts to its cutoff (1g); zeros otherwise
    colv = lambda s: col_t[s].reindex(PLAY_TYPES).fillna(0.0).to_numpy(float)
    rowv = lambda s: row_t[s].reindex(players).fillna(0.0).to_numpy(float)

    # Unlisted attempts per play in each play type, to turn tagged shots into plays
    fga_pp = np.where(colv("POSS") > 0, colv("FGA") / np.where(colv("POSS") > 0, colv("POSS"), 1.0), 0.9)
    fga_pp = np.clip(fga_pp, 0.3, 1.5)
    min_fga = np.minimum(min_fga, np.clip(rowv("FGA"), 0, None)[:, None])   # never above his attempts
    lo_plays = np.where(free, np.maximum(min_fga / fga_pp[None, :], fl["POSS"]), 0.0)
    plays, above = fill_plays(E, free, rowv("POSS"), colv("POSS"), lo_plays)

    out = {"POSS": plays}
    # Other stats: start from the filled plays x the team's unlisted rate per play in that play type
    def per_play(s: str) -> np.ndarray:
        p = colv("POSS")
        return np.where(p > 0, colv(s) / np.where(p > 0, p, 1.0), 0.0)

    zero = np.zeros_like(plays)
    # A play ends in at most one shot and at most 3 points (and-ones aside); what the caps can't place
    # is spread later with the player's remainder
    out["FGA"] = rake(plays * per_play("FGA"), np.clip(rowv("FGA"), 0, None), np.clip(colv("FGA"), 0, None),
                      np.minimum(np.where(free, np.maximum(min_fga, fl["FGA"]), 0.0), plays), np.where(free, plays, 0.0))
    out["FGM"] = rake(plays * per_play("FGM"), np.clip(rowv("FGM"), 0, None), np.clip(colv("FGM"), 0, None),
                      np.minimum(fl["FGM"], out["FGA"]), out["FGA"])
    out["FG3M"] = rake(plays * per_play("FG3M"), np.clip(rowv("FG3M"), 0, None), np.clip(colv("FG3M"), 0, None),
                       np.minimum(fl["FG3M"], out["FGM"]), out["FGM"])
    out["PTS"] = rake(plays * per_play("PTS"), np.clip(rowv("PTS"), 0, None), np.clip(colv("PTS"), 0, None),
                      np.minimum(fl["PTS"], 3 * plays), np.where(free, 3 * plays, 0.0))
    out["TOV"] = rake(plays * per_play("TOV"), np.clip(rowv("TOV"), 0, None), np.clip(colv("TOV"), 0, None),
                      np.minimum(fl["TOV"], plays), np.where(free, plays, 0.0))

    res = c.copy()
    idx = pd.MultiIndex.from_product([players, PLAY_TYPES], names=["PLAYER_ID", "PLAY_TYPE"])
    for s, g in out.items():
        v = pd.Series(g.ravel(), index=idx).reindex(res.index)
        res[s] = res[s].where(~res["free"].astype(bool), v)
    res["ABOVE_CAP"] = pd.Series(above.ravel(), index=idx).reindex(res.index).fillna(0.0)
    return res.reset_index()


# ── Season ───────────────────────────────────────────────────────────────────

def fill_season(df_pt: pd.DataFrame, team_tot: pd.DataFrame, team_games: pd.DataFrame,
                off_poss: pd.Series, positions: pd.Series, cfg: dict, season: str, raw_dir: str,
                staging_dir: str, slug: str, seen_filter=None) -> pd.DataFrame:
    """
    Args:
        df_pt:      NBA.com play-type rows (PLAYER_ID, TEAM_ID, PLAY_TYPE, POSS, PTS, FGA, FGM,
                    EFG_PCT, TOV_POSS_PCT, GP), one per player x team x play type.
        team_tot:   NBA.com team totals by TEAM_ID x PLAY_TYPE (same columns).
        team_games: player x team games, minutes and box score (nba_player_team_games.parquet).
        off_poss:   offensive possessions by PLAYER_ID (play-by-play), season total.
        positions:  Basketball-Reference position index by PLAYER_ID.
        cfg:        FILL_POSITION_COEFS, FILL_RATIO_FLOOR, FILL_PADDING_POSS, FILL_HISTORY_SEASONS,
                    FILL_HISTORY_WEIGHTS, FILL_FT_OUTSIDE.
        seen_filter: applied to the rows listed on an earlier day before they are used (the playoffs
                    take play-in games out of them as from today's rows).
    Returns one row per player x team x play type (OUT_COLS). SOURCE: listed (NBA.com today),
    kept (an earlier day's row, 1b) or filled (1a).
    """
    tg = team_games.copy()
    tg = tg[tg["GP"] > 0]
    key = ["PLAYER_ID", "TEAM_ID"]

    # 1d: free throws outside play types come off his box score
    sft = special_ft(os.path.join(raw_dir, "nba_pbp_special_ft.parquet"), cfg["FILL_FT_OUTSIDE"])
    tg = tg.merge(sft.rename(columns={"FTA": "X_FTA", "FTM": "X_FTM"}), on=key, how="left")
    tg[["X_FTA", "X_FTM"]] = tg[["X_FTA", "X_FTM"]].fillna(0.0)
    tg["box_POSS"] = tg["FGA"] + 0.44 * (tg["FTA"] - tg["X_FTA"]) + tg["TOV"]
    tg["box_PTS"] = tg["PTS"] - tg["X_FTM"]
    for s in ("FGA", "FGM", "FG3M", "TOV"):
        tg[f"box_{s}"] = tg[s]

    # Possessions per stint: his season possessions split by minutes; without them, minutes x
    # the league's possessions per minute
    tg["off_poss_season"] = tg["PLAYER_ID"].map(off_poss)
    has = tg["off_poss_season"].notna()
    per_min = (tg.loc[has].drop_duplicates("PLAYER_ID")["off_poss_season"].sum()
               / tg.loc[has].groupby("PLAYER_ID")["MIN"].sum().sum())
    min_tot = tg.groupby("PLAYER_ID")["MIN"].transform("sum")
    tg["OFF_POSS"] = np.where(has, tg["off_poss_season"] * tg["MIN"] / min_tot.where(min_tot > 0, 1.0),
                              tg["MIN"] * per_min)

    # 1c: scale team totals and listed rows by the team's games / its games in the play-type data
    tt = counts(team_tot)
    # A team's games left out until NBA.com posts their tracking data (TEAM_HELD_BACK) may already be in
    # its play-type data; its totals then come down by up to those games
    teams = tg.drop_duplicates("TEAM_ID").set_index("TEAM_ID")
    team_gp = teams["TEAM_GP"]
    held = teams["TEAM_HELD_BACK"] if "TEAM_HELD_BACK" in teams else pd.Series(0, index=teams.index)
    floor = (team_gp / (team_gp + held)).where(team_gp + held > 0, 1.0)
    tt["f"] = (tt["TEAM_ID"].map(team_gp) / tt["GP"]).fillna(1.0)
    tt["f"] = tt["f"].clip(lower=tt["TEAM_ID"].map(floor).fillna(1.0).clip(upper=1.0))
    listed = counts(df_pt)
    listed = listed.merge(tt[["TEAM_ID", "PLAY_TYPE", "f"]], on=["TEAM_ID", "PLAY_TYPE"], how="left")
    listed["f"] = listed["f"].fillna(1.0)
    for s in STATS:
        tt[s] = tt[s] * tt["f"]
        listed[s] = listed[s] * listed["f"]
    n_scaled = int((tt["f"] != 1).sum())
    listed["SOURCE"] = "listed"

    # 1b: rows listed on an earlier day and missing today, at their last listed numbers
    seen_path = os.path.join(raw_dir, "nba_playtypes_last_seen.parquet")
    if os.path.exists(seen_path):
        seen = pd.read_parquet(seen_path)
        seen = counts(seen_filter(seen) if seen_filter is not None else seen)
        have = set(map(tuple, listed[["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]].to_numpy()))
        kept = seen[[tuple(k) not in have for k in seen[["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]].to_numpy()]]
        kept = kept.assign(SOURCE="kept")
        if len(kept):
            print(f"[INFO] Play-type fill: kept {len(kept)} rows NBA.com listed earlier and dropped since "
                  f"({kept['POSS'].sum():.0f} plays)")
        listed = pd.concat([listed, kept], ignore_index=True)
    known = listed[["PLAYER_ID", "TEAM_ID", "PLAY_TYPE", *STATS, "GP", "SOURCE"]].copy()
    known = known.groupby(["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"], as_index=False).agg(
        {**{s: "sum" for s in STATS}, "GP": "max", "SOURCE": "first"})

    # 1g: rows NBA.com doesn't list, from the Synergy archive
    K3 = ["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]
    mode = cfg.get("FILL_SYNERGY" if slug == "regular" else "FILL_SYNERGY_PLAYOFFS", {}).get(season)
    floors = pd.DataFrame(columns=K3 + FLOORS)
    if mode:
        syn = synergy_rows(raw_dir)
        have = set(map(tuple, known[K3].to_numpy()))
        unl = syn[[tuple(k) not in have for k in syn[K3].to_numpy()]]
        if mode == "full":
            # Where both list a row, the better source is the one that saw more of his games: NBA.com's
            # row unless it covers fewer games than he played (box score) and Synergy's covers more
            # (2014-15, 2015-16 and 2019-20 to 2022-23 have NBA.com rows missing half his games or more).
            # Synergy's own games count can run high (Westbrook 2013-14: 52 against 46 played), so it
            # counts only up to his box-score games.
            both = (known.merge(syn, on=K3, suffixes=("", "_syn"))
                         .merge(tg[key + ["GP"]].rename(columns={"GP": "GP_box"}), on=key))
            swap = both[(both["GP"] < both["GP_box"])
                        & (np.minimum(both["GP_syn"], both["GP_box"]) > both["GP"])]
            if len(swap):
                idx = pd.MultiIndex.from_frame(swap[K3])
                drop = pd.MultiIndex.from_frame(known[K3]).isin(idx)
                rep = syn.set_index(K3).loc[idx].reset_index()
                gain = rep["POSS"].sum() - swap["POSS"].sum()
                known = pd.concat([known[~drop], rep.assign(SOURCE="synergy")], ignore_index=True)
                print(f"[INFO] Play-type fill: {len(swap)} NBA.com rows miss games Synergy's rows cover; took "
                      f"Synergy's ({gain:+.0f} plays)")
            known = pd.concat([known, unl.assign(SOURCE="synergy")], ignore_index=True)
            print(f"[INFO] Play-type fill: {len(unl)} rows NBA.com doesn't list taken from the Synergy archive "
                  f"({unl['POSS'].sum():.0f} plays)")
        elif mode == "to_date":
            floors = unl[K3 + STATS].rename(columns={s: f"FLOOR_{s}" for s in STATS})
            print(f"[INFO] Play-type fill: {len(unl)} rows NBA.com doesn't list have Synergy's counts to its "
                  f"cutoff as minimums ({unl['POSS'].sum():.0f} plays)")
        else:
            raise ValueError(f"FILL_SYNERGY[{season}] = {mode!r}: expected 'full' or 'to_date'")

    # Every player x team x play type
    grid = tg[key + ["OFF_POSS", "GP"]].rename(columns={"GP": "STINT_GP"}).merge(
        pd.DataFrame({"PLAY_TYPE": PLAY_TYPES}), how="cross")
    extra = known.merge(grid[key + ["PLAY_TYPE"]], how="left", indicator=True)
    extra = extra[extra["_merge"] == "left_only"].drop(columns="_merge")
    if len(extra):   # listed rows for a player x team the game log doesn't have: kept as they are
        print(f"[WARN] Play-type fill: {extra[key].drop_duplicates().shape[0]} listed player-teams not in the "
              f"game log; kept as listed")
    cells = grid.merge(known, on=key + ["PLAY_TYPE"], how="left")
    if mode == "full":   # Synergy lists every row with a play, so a row neither one lists had none
        none = cells["SOURCE"].isna()
        cells.loc[none, STATS + ["GP"]] = 0.0
        cells.loc[none, "SOURCE"] = "none"
    cells["free"] = cells["SOURCE"].isna()
    cells = cells.merge(floors, on=K3, how="left")
    cells[FLOORS] = cells[FLOORS].astype(float).fillna(0.0)

    # Expected plays: his rate per possession (previous seasons + this season's other teams),
    # padded toward the rate for his position
    lg_rate = (tt.groupby("PLAY_TYPE")["POSS"].sum() / tg["OFF_POSS"].sum())
    pos = cells["PLAYER_ID"].map(positions)
    ratio = pd.Series(1.0, index=cells.index)
    for p, s in API_TO_SLUG.items():
        m = cells["PLAY_TYPE"] == p
        r = np.poly1d(cfg["FILL_POSITION_COEFS"][s])(pos[m].to_numpy(float))
        ratio[m] = np.where(pos[m].notna(), np.clip(r, cfg["FILL_RATIO_FLOOR"], None), 1.0)
    pos_rate = ratio * cells["PLAY_TYPE"].map(lg_rate).fillna(0.0)

    hist = history(staging_dir, season, slug, cfg["FILL_HISTORY_SEASONS"],
                   cfg["FILL_HISTORY_WEIGHTS"]).set_index(["PLAYER_ID", "PLAY_TYPE"])
    own = cells[~cells["free"]].groupby(["PLAYER_ID", "PLAY_TYPE"])[["POSS", "OFF_POSS"]].sum()
    k_ = list(zip(cells["PLAYER_ID"], cells["PLAY_TYPE"]))
    h_pl = hist["POSS"].reindex(k_).astype(float).fillna(0.0).to_numpy()
    h_po = hist["OFF_POSS"].reindex(k_).astype(float).fillna(0.0).to_numpy()
    # this season's other-team rows: only for a traded player, and only his other teams' rows
    o_pl = own["POSS"].reindex(k_).fillna(0.0).to_numpy()
    o_po = own["OFF_POSS"].reindex(k_).fillna(0.0).to_numpy()
    o_pl = o_pl - np.where(cells["free"], 0.0, cells["POSS"].fillna(0.0))
    o_po = o_po - np.where(cells["free"], 0.0, cells["OFF_POSS"])
    K = cells["PLAY_TYPE"].map(API_TO_SLUG).map(cfg["FILL_PADDING_POSS"]).to_numpy(float)
    rate = (h_pl + o_pl + K * pos_rate) / (h_po + o_po + K)
    cells["EXPECTED"] = rate * cells["OFF_POSS"]
    if mode == "to_date":
        # What Synergy saw to its cutoff, plus his expected plays in the games after it
        cov = pd.read_parquet(os.path.join(raw_dir, "synergy_coverage.parquet")).set_index(key)
        after = (1 - cov["MIN_COVERED"] / cov["MIN"].where(cov["MIN"] > 0)).clip(0, 1)
        after = after.reindex(pd.MultiIndex.from_frame(cells[key])).fillna(1.0).to_numpy()
        cells["EXPECTED"] = np.where(cells["free"], cells["FLOOR_POSS"] + cells["EXPECTED"] * after,
                                     cells["EXPECTED"])

    # Minimum attempts from tagged shots
    tags = shot_tags(os.path.join(raw_dir, "nba_pbp_shots.parquet"), season)
    cells = cells.merge(tags, on=key, how="left")
    for c in ("putback", "transition", "cutting"):
        cells[c] = cells[c].fillna(0.0) if c in cells else 0.0
    cells["MIN_FGA"] = 0.0
    cells.loc[cells["PLAY_TYPE"] == "OffRebound", "MIN_FGA"] = cells["putback"]
    cells.loc[cells["PLAY_TYPE"] == "Transition", "MIN_FGA"] = cells["transition"]
    grp = cells["PLAY_TYPE"].isin(CUT_GROUP)
    listed_cut = cells["FGA"].where(grp & ~cells["free"], 0.0).fillna(0.0)
    listed_cut = listed_cut.groupby([cells["PLAYER_ID"], cells["TEAM_ID"]]).transform("sum")
    need = (cells["cutting"] - listed_cut).clip(lower=0.0).astype(float)
    gfree = grp & cells["free"]
    w = cells["EXPECTED"].where(gfree, 0.0)
    wsum = w.groupby([cells["PLAYER_ID"], cells["TEAM_ID"]]).transform("sum")
    cells.loc[gfree, "MIN_FGA"] = (need * w / wsum.where(wsum > 0))[gfree].fillna(0.0)
    cells.loc[~cells["free"], "MIN_FGA"] = 0.0

    # Edges: rows = his box score left after his known rows; columns = the team's totals left
    known_pt = cells[~cells["free"]].groupby(key)[STATS].sum()
    rows = tg.set_index(key)[[f"box_{s}" for s in STATS]].rename(columns=lambda c: c[4:])
    rows_left = rows.sub(known_pt.reindex(rows.index).fillna(0.0))
    known_tm = cells[~cells["free"]].groupby(["TEAM_ID", "PLAY_TYPE"])[STATS].sum()
    cols_left = tt.set_index(["TEAM_ID", "PLAY_TYPE"])[STATS].sub(
        known_tm.reindex(tt.set_index(["TEAM_ID", "PLAY_TYPE"]).index).fillna(0.0))

    out = []
    for team, cg in cells.groupby("TEAM_ID"):
        r = rows_left.xs(team, level="TEAM_ID")
        if team in cols_left.index.get_level_values(0):
            col = cols_left.xs(team, level="TEAM_ID")
        else:
            col = pd.DataFrame(0.0, index=PLAY_TYPES, columns=STATS)
        cg = cg.copy()
        for s in STATS:
            cg[s] = cg[s].astype(float)
        out.append(fill_team(cg, r, col))
    cells = pd.concat(out, ignore_index=True)

    # Each player's remainder (box score the team totals don't hold) spread over his play types in
    # proportion; makes go only where there's room under attempts (3PM under makes)
    tot = cells.groupby(key)[STATS].transform("sum")
    box = rows.reindex(pd.MultiIndex.from_frame(cells[key]))
    by = [cells["PLAYER_ID"], cells["TEAM_ID"]]
    for s in STATS:
        left = (box[s].to_numpy() - tot[s].to_numpy())
        above_floor = (cells[s] - cells[f"FLOOR_{s}"]).clip(lower=0.0)   # a cut never goes below 1g's minimum
        if s in ("FGM", "FG3M"):
            room = (cells["FGA"] - cells["FGM"]) if s == "FGM" else (cells["FGM"] - cells["FG3M"])
            basis = np.where(left > 0, room.clip(lower=0.0), above_floor)
        else:
            basis = np.where(left > 0, cells[s].clip(lower=0.0), above_floor)
        basis = pd.Series(basis, index=cells.index)
        bsum = basis.groupby(by).transform("sum")
        alt = cells["POSS"].clip(lower=0.0) + 1e-9
        share = np.where(bsum > 0, basis / bsum.where(bsum > 0, 1.0), alt / alt.groupby(by).transform("sum"))
        cells[s] = (cells[s] + left * share).clip(lower=0.0)
    # Every turnover ends a possession: a row's turnovers above its possessions (his missing turnovers
    # spread where his turnovers already are) go to his other rows, in proportion to their turnovers,
    # where there's room
    cap = cells["POSS"].clip(lower=0.0)
    for _ in range(20):
        over = (cells["TOV"] - cap).clip(lower=0.0)
        if over.sum() < 1e-9:
            break
        cells["TOV"] = cells["TOV"] - over
        room = (cap - cells["TOV"]).clip(lower=0.0)
        w = cells["TOV"].where(room > 1e-9, 0.0)
        wsum = w.groupby(by).transform("sum")
        rsum = room.groupby(by).transform("sum")
        share = np.where(wsum > 0, w / wsum.where(wsum > 0, 1.0), room / rsum.where(rsum > 0, 1.0))
        cells["TOV"] = cells["TOV"] + over.groupby(by).transform("sum") * share
    cells["FGM"] = np.minimum(cells["FGM"], cells["FGA"])
    cells["FG3M"] = np.minimum(cells["FG3M"], cells["FGM"])
    cells["SOURCE"] = cells["SOURCE"].fillna("filled")
    cells["GP"] = cells["GP"].fillna(0.0)

    if len(extra):
        extra = extra.assign(OFF_POSS=np.nan, EXPECTED=np.nan, ABOVE_CAP=0.0)
        cells = pd.concat([cells, extra], ignore_index=True)

    f = cells["SOURCE"] == "filled"
    print(f"[INFO] Play-type fill: scaled {n_scaled} team play-type totals for missing games; filled "
          f"{cells.loc[f, 'POSS'].sum():.0f} plays in {int((f & (cells['POSS'] >= 0.5)).sum())} cells "
          f"({cells.loc[f, 'ABOVE_CAP'].sum():.0f} above {CAP:.0f}); every player's play types now add up "
          f"to his box score")
    return cells[OUT_COLS].sort_values(["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]).reset_index(drop=True)


def to_wide(cells: pd.DataFrame, df_pt: pd.DataFrame) -> pd.DataFrame:
    """One row per player: nba_pt_{slug}__{POSS, PTS, FGA, FGM, FG3M, TOV, PPP, TOV_POSS_PCT, GP,
    SCORE_POSS_PCT, PERCENTILE, LISTED} summed over teams, and nba_pt__EST_SHARE: the share of his
    play-type plays given above 10 in the grid (docs/filling_every_cell_plan.md, 1f).
    SCORE_POSS_PCT and PERCENTILE are NBA.com's, from his biggest listed row (blank if none)."""
    g = cells.groupby(["PLAYER_ID", "PLAY_TYPE"])
    agg = g[STATS + ["GP"]].sum()
    agg["LISTED"] = g["SOURCE"].agg(lambda s: bool((~s.isin(["filled", "none"])).any()))
    nba = (df_pt.sort_values("POSS", ascending=False).drop_duplicates(["PLAYER_ID", "PLAY_TYPE"])
           .set_index(["PLAYER_ID", "PLAY_TYPE"]))
    for c in ("SCORE_POSS_PCT", "PERCENTILE"):
        agg[c] = nba[c].reindex(agg.index) if c in nba.columns else np.nan
    agg["PPP"] = (agg["PTS"] / agg["POSS"].where(agg["POSS"] > 0)).round(3)
    agg["TOV_POSS_PCT"] = agg["TOV"] / agg["POSS"].where(agg["POSS"] > 0)
    frames = []
    for api, s in API_TO_SLUG.items():
        sub = agg.xs(api, level="PLAY_TYPE") if api in agg.index.get_level_values(1) else agg.iloc[:0].droplevel(1)
        frames.append(sub.rename(columns=lambda c: f"nba_pt_{s}__{c}"))
    wide = pd.concat(frames, axis=1)
    tot = cells.groupby("PLAYER_ID")[["POSS", "ABOVE_CAP"]].sum()
    wide["nba_pt__EST_SHARE"] = (tot["ABOVE_CAP"] / tot["POSS"].where(tot["POSS"] > 0)).reindex(wide.index).fillna(0.0)
    wide.index.name = "PLAYER_ID"
    return wide.reset_index()
