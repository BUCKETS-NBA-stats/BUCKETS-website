"""
scripts/calculate/shot_zones.py

Estimates where each player's shots in each play type came from: 0-3 ft, 3-10 ft, 10-16 ft, 16 ft to
the 3-point line, and 3PT. Used by build_season.py for the shot-zone columns by context (On-ball,
Off-ball, Partner, Space, Crash, Transition). Spec: docs/calculation_spec.md, "Shot zones by context".

NBA.com doesn't say which play type each shot came from. We know, for each player:
    by play type    FGA, FGM, and 3PM (from eFG%, see build_stage_season.add_fg3m)
    by zone         share of FGA and FG% in each of the five zones (Basketball-Reference)
    by kind         catch-and-shoot and pull-up twos and threes, attempts and makes (NBA.com tracking)

We start from a league-wide table of how each play type's shots usually split (ZONE_TABLE below) and
rescale each player's grid until it matches his own totals by play type and by zone.

Threes first. His 3PM in each play type is split into catch-and-shoot and pull-up makes (table, then
    matched to his tracking makes by kind). His 3PA in each play type is estimated two ways and blended:
    (a) those makes / his own 3P% on each kind; (b) FGA - 2PM / the 2P% expected there. Each counts in
    proportion to 1 / its expected error squared: luck in makes, plus how far the percentage it
    rests on can sit from his real one in that play type (TAU_3PCT, TAU_2PCT, fitted in
    scripts/analysis/fit_shot_zone_blend.py). Over all play types they add up to his real 3PA.
Then twos. His 2PA in each play type (FGA - 3PA) are spread across 0-3, 3-10, 10-16 and 16 ft-3PT, with
    the two mid-range zones split again into catch-and-shoot and pull-up. We start from the table and
    rescale until his 2PA by play type and by zone match. 2PM are then spread the same way, starting from
    each zone's FG% times the play type's league factor (league_numbers, fg_factor).
"""

import numpy as np
import pandas as pd

ZONES = ["0-3 ft", "3-10 ft", "10-16 ft", "16 ft-3PT", "3PT"]
BBREF_ZONES = ["00_03", "03_10", "10_16", "16_xx", "fg3a"]           # same order as ZONES

# 8 cells per play type: twos by zone (mid-range split catch-and-shoot / pull-up), threes by kind
CELLS = ["0-3", "3-10", "10-16 cs", "10-16 pu", "16-3 cs", "16-3 pu", "3 cs", "3 pu"]
CELL_ZONE = [0, 1, 2, 2, 3, 3, 4, 4]                                 # index into ZONES
TWO_CELLS = slice(0, 6)
THREE_CELLS = slice(6, 8)

SLUGS = ["iso", "prballhandler", "postup", "misc", "prrollman", "handoff",
         "spotup", "offscreen", "cut", "offrebound", "transition"]

# League-wide starting table, per play type:
#   twos:   share of the play type's 2PA in 0-3, 3-10, 10-16, 16 ft-3PT (sums to 1)
#   cs2:    share of its 2-point jump shots (10 ft and out) that are catch-and-shoot
#   cs3:    share of its threes that are catch-and-shoot
# On-ball play types (iso, ball handler, post-up, misc) never catch and shoot.
ZONE_TABLE = {
    #                  0-3   3-10  10-16 16-3PT   cs2   cs3
    "iso":           ((0.35, 0.25, 0.20, 0.20), 0.00, 0.00),  # drives, and pull-ups off the dribble
    "prballhandler": ((0.35, 0.30, 0.18, 0.17), 0.00, 0.00),  # drives, floaters, pull-ups
    "postup":        ((0.35, 0.40, 0.20, 0.05), 0.00, 0.00),  # hooks and short shots; some turnarounds
    "misc":          ((0.45, 0.25, 0.15, 0.15), 0.00, 0.00),  # scrambles near the rim, late-clock shots
    "prrollman":     ((0.65, 0.22, 0.08, 0.05), 0.80, 0.95),  # rolls finish at the rim; pops catch and shoot
    "handoff":       ((0.40, 0.25, 0.17, 0.18), 0.10, 0.35),  # received on the move: drives and pull-ups
    "spotup":        ((0.30, 0.25, 0.22, 0.23), 0.35, 0.92),  # mostly catch-and-shoot threes; twos attack closeouts
    "offscreen":     ((0.25, 0.25, 0.25, 0.25), 0.35, 0.75),  # twos less often at the rim than spot-ups; more pull-up threes
    "cut":           ((0.80, 0.20, 0.00, 0.00), 0.00, 1.00),  # finishes at the rim
    "offrebound":    ((0.80, 0.20, 0.00, 0.00), 0.00, 1.00),  # putbacks at the rim
    "transition":    ((0.70, 0.20, 0.08, 0.02), 0.05, 0.60),  # layups and dunks; pull-up jumpers; trailing threes
}

RIM_ONLY = ["cut", "offrebound"]
IPF_ITERS = 30
# How far his 3P% on a kind of three in one play type, and his 2P% in one play type, typically sit from
# the percentages we use for them (his 3P% on that kind over all play types; the 2P% expected from the
# table's zone mix at his zone FG%), beyond luck. Fitted on 2013-14 to 2025-26
# (scripts/analysis/fit_shot_zone_blend.py).
TAU_3PCT = 0.0
TAU_2PCT = 0.022


def _start_grid() -> tuple[np.ndarray, np.ndarray]:
    """(twos 11x6 shares of 2PA, threes 11x2 shares of 3s) from ZONE_TABLE."""
    two = np.zeros((len(SLUGS), 6))
    three = np.zeros((len(SLUGS), 2))
    for i, s in enumerate(SLUGS):
        (z03, z310, z1016, z16), cs2, cs3 = ZONE_TABLE[s]
        two[i] = [z03, z310, z1016 * cs2, z1016 * (1 - cs2), z16 * cs2, z16 * (1 - cs2)]
        three[i] = [cs3, 1 - cs3]
    return two, three


def _group(cells: list[list[int]], n: int) -> np.ndarray:
    """Cells x groups 0/1 matrix; cells in no group are left alone when that margin is matched."""
    G = np.zeros((n, len(cells)))
    for j, idx in enumerate(cells):
        G[idx, j] = 1.0
    return G


def _rake(start: np.ndarray, rows: np.ndarray, hard: list, soft: list = ()) -> np.ndarray:
    """
    Scale the grid in turn to match each margin, then the rows, for IPF_ITERS rounds; then the same with
    the hard margins only, so a soft margin that can't be met (his tracking split asks for catch-and-shoot
    shots his play types can't hold) doesn't pull the hard ones off. Ends on rows (exact).
    Each margin is (G, targets): G is cells x groups (from _group), targets one total per group.
    """
    g = start.astype(float).copy()
    for phase in (list(soft) + list(hard), list(hard)):
        if not phase:
            continue
        for _ in range(IPF_ITERS):
            for G, t in phase:
                cur = g.sum(axis=0) @ G
                f = np.divide(t, cur, out=np.ones_like(cur), where=cur > 0)
                g = g * (G @ f + (1.0 - G.sum(axis=1)))[None, :]
            rs = g.sum(axis=1)
            g = g * np.divide(rows, rs, out=np.zeros_like(rows, dtype=float), where=rs > 0)[:, None]
    # rows whose allowed cells are all empty after scaling: fall back to the starting shares
    rs = g.sum(axis=1)
    lost = (rows > 0) & (rs <= 0)
    if lost.any():
        st = start[lost]
        g[lost] = st / st.sum(axis=1, keepdims=True).clip(min=1e-12) * rows[lost, None]
    return g


# margins over the cells: twos by zone, two-point jumpers by kind, threes by kind
_ZONE2 = _group([[0], [1], [2, 3], [4, 5]], 6)
_KIND2 = _group([[2, 4], [3, 5]], 6)
_KIND3 = _group([[0], [1]], 2)


def his_pcts(trk: dict, lg: dict) -> tuple[np.ndarray, np.ndarray]:
    """His own catch-and-shoot / pull-up 3P% and 2P% (on jumpers); the league's where he has no attempts."""
    def own(k: str, n: str) -> float:
        a = trk[f"{k}_FG{n}A"]
        return trk[f"{k}_FG{n}M"] / a if a > 0 else lg[f"{k}{n}"]
    return np.array([own("cs", "3"), own("pu", "3")]), np.array([own("cs", "2"), own("pu", "2")])


def cell_fg(zone_fg: np.ndarray, p2kind: np.ndarray) -> np.ndarray:
    """His FG% in each two-point cell: zone FG%, mid-range split by his catch-and-shoot vs pull-up 2P%."""
    zf = np.nan_to_num(zone_fg[:4], nan=0.0)
    rel = p2kind / p2kind.mean() if p2kind.mean() > 0 else np.ones(2)
    return np.array([zf[0], zf[1], zf[2] * rel[0], zf[2] * rel[1], zf[3] * rel[0], zf[3] * rel[1]])


def cell_values(cfg: np.ndarray, fg_factor: np.ndarray) -> np.ndarray:
    """Expected makes per attempt in each play type x two-point cell: his cell FG% x the play type's factor."""
    return np.clip(fg_factor[:, None] * cfg[None, :], 0.01, 0.99)


def split_3pm(pt_fg3m: np.ndarray, trk: dict, p3: np.ndarray) -> np.ndarray:
    """His 3PM in each play type split into catch-and-shoot / pull-up, matched to his tracking makes by kind."""
    _, three0 = _start_grid()
    m3 = pt_fg3m.sum()
    if m3 <= 0:
        return np.zeros((len(SLUGS), 2))
    k3 = trk["cs_FG3M"] + trk["pu_FG3M"]
    cs_share = trk["cs_FG3M"] / k3 if k3 > 0 else 0.5
    return _rake(three0 * p3 * pt_fg3m[:, None], pt_fg3m, [],
                 [(_KIND3, np.array([cs_share, 1 - cs_share]) * m3)])


def three_estimates(pt_fga, pt_fg2m, mk3, p3, v) -> dict[str, np.ndarray]:
    """
    3PA per play type two ways, with the parts of each one's expected error:
        a:  his makes there / his 3P% on each kind          luck_a, lev_a (change per point of 3P%)
        b:  FGA - 2PM / the 2P% expected there               luck_b, lev_b (change per point of 2P%)
    v: cell_values for this player. Expected 2P% = the table's zone mix at v.
    """
    two0, _ = _start_grid()
    p3c = np.clip(p3, 0.05, 1.0)
    a = (mk3 / p3c).sum(axis=1)
    luck_a = (np.maximum(mk3, 1.0) * (1 - p3c) / p3c ** 2).sum(axis=1)
    lev_a = (mk3 / p3c ** 2).sum(axis=1)
    p2 = np.clip((two0 * v).sum(axis=1), 0.05, 0.95)
    b = pt_fga - pt_fg2m / p2
    luck_b = np.maximum(pt_fg2m, 1.0) * (1 - p2) / p2 ** 2
    lev_b = pt_fg2m / p2 ** 2
    return {"a": a, "luck_a": luck_a, "lev_a": lev_a, "b": b, "luck_b": luck_b, "lev_b": lev_b, "p2": p2}


def player_grid(pt_fga, pt_fgm, pt_fg3m, zone_share, zone_fg, trk, lg) -> tuple[np.ndarray, np.ndarray]:
    """
    One player's estimated attempts and makes, play type (SLUGS) x cell (CELLS).

    Args:
        pt_fga, pt_fgm, pt_fg3m: arrays over SLUGS (0 where no row).
        zone_share, zone_fg:     arrays over BBREF_ZONES (shares rescaled to sum to 1).
        trk:                     dict with cs_FG2A, cs_FG2M, cs_FG3A, cs_FG3M, pu_FG2A, pu_FG2M, pu_FG3A, pu_FG3M.
        lg:                      league numbers from league_numbers().
    """
    two0, three0 = _start_grid()
    att = np.zeros((len(SLUGS), len(CELLS)))
    mk = np.zeros_like(att)
    tot_fga = pt_fga.sum()
    if tot_fga <= 0:
        return att, mk

    p3, p2kind = his_pcts(trk, lg)
    cfg = cell_fg(zone_fg, p2kind)
    v = cell_values(cfg, lg["fg_factor"])
    zf = np.nan_to_num(zone_fg[:4], nan=0.0)
    pt_fg2m = np.maximum(pt_fgm - pt_fg3m, 0.0)
    rim_only = np.isin(SLUGS, RIM_ONLY)

    # ── Threes: split each play type's 3PM into catch-and-shoot / pull-up, then attempts ──
    m3 = pt_fg3m.sum()
    target3 = zone_share[4] * tot_fga
    if m3 > 0 or target3 > 0:
        mk[:, THREE_CELLS] = split_3pm(pt_fg3m, trk, p3)
        e = three_estimates(pt_fga, pt_fg2m, mk[:, THREE_CELLS], p3, v)
        var_a = e["luck_a"] + (e["lev_a"] * TAU_3PCT) ** 2
        var_b = e["luck_b"] + (e["lev_b"] * TAU_2PCT) ** 2
        a3 = (e["a"] / var_a + e["b"] / var_b) / (1 / var_a + 1 / var_b)
        # cuts and putbacks: threes from his makes only (their twos say nothing about threes)
        a3 = np.where(rim_only, e["a"], a3)
        # threes can't be fewer than his 3PM, or leave fewer twos than his 2PM; in total they match
        # his real 3PA (his 3PT share x his play-type FGA)
        lo, hi = pt_fg3m, np.maximum(pt_fga - pt_fg2m, pt_fg3m)
        a3 = np.clip(a3, lo, hi)
        if a3.sum() <= 0 and target3 > 0:
            # threes but no makes, and his twos leave no room by the blend: spread his 3PA by each
            # play type's league 3PM per FGA, or by FGA where the league has none
            w = pt_fga * lg["fg3_rate"] * ~rim_only
            a3 = w if w.sum() > 0 else pt_fga * ~rim_only
        for _ in range(10):
            a3 = np.clip(a3, lo, hi)
            if a3.sum() > 0 and abs(a3.sum() - target3) > 1e-6:
                a3 = a3 * target3 / a3.sum()
        a3 = np.clip(a3, lo, hi)
        # split into catch-and-shoot / pull-up like his makes, then match his tracking 3PA by kind
        p3c = np.clip(p3, 0.05, 1.0)
        mshare = np.divide(mk[:, THREE_CELLS] / p3c, e["a"][:, None], out=three0.copy(),
                           where=e["a"][:, None] > 0)
        k3a = trk["cs_FG3A"] + trk["pu_FG3A"]
        cs_a = trk["cs_FG3A"] / k3a if k3a > 0 else 0.5
        att[:, THREE_CELLS] = _rake(mshare * a3[:, None] + 1e-9 * three0, a3, [],
                                    [(_KIND3, np.array([cs_a, 1 - cs_a]) * a3.sum())])
        att[:, THREE_CELLS] = np.maximum(att[:, THREE_CELLS], mk[:, THREE_CELLS])

    # ── Twos ──
    a2 = np.maximum(pt_fga - att[:, THREE_CELLS].sum(axis=1), 0.0)
    m2 = np.clip(pt_fg2m, 0.0, a2)
    if a2.sum() > 0:
        z = zone_share[:4] * zone_share[:4].sum() ** -1 if zone_share[:4].sum() > 0 else np.array([.25] * 4)
        k2a = trk["cs_FG2A"] + trk["pu_FG2A"]
        cs2 = trk["cs_FG2A"] / k2a if k2a > 0 else 0.15
        zone_a = z * a2.sum()
        kind_a = np.array([cs2, 1 - cs2]) * (zone_a[2] + zone_a[3])

        att[:, TWO_CELLS] = _rake(two0 * a2[:, None], a2, [(_ZONE2, zone_a)], [(_KIND2, kind_a)])

        # makes: start from each cell's expected FG%, match his 2PM by play type and by zone
        zone_m = zone_a * zf
        if zone_m.sum() > 0 and m2.sum() > 0:
            zone_m *= m2.sum() / zone_m.sum()
            g = _rake(att[:, TWO_CELLS] * v, m2, [(_ZONE2, zone_m)])
            # makes can't exceed attempts: cap, then put the rest back where there's room in the row
            for _ in range(5):
                g = np.minimum(g, att[:, TWO_CELLS])
                short = m2 - g.sum(axis=1)
                room = att[:, TWO_CELLS] - g
                rs = room.sum(axis=1)
                if (short <= 1e-9).all():
                    break
                g += room * np.divide(short, rs, out=np.zeros_like(rs), where=rs > 0)[:, None]
            mk[:, TWO_CELLS] = g
    return att, mk


_KCOLS = [f"{k}_{s}" for k in ("cs", "pu") for s in ("FG2A", "FG2M", "FG3A", "FG3M")]
_SH_COLS = [f"share_{z}" for z in BBREF_ZONES]
_FG_COLS = [f"fg_{z}" for z in BBREF_ZONES]


def inputs_from_staging(st: pd.DataFrame) -> pd.DataFrame:
    """estimate() input columns from a staging DataFrame indexed by PLAYER_ID (one row per player)."""
    d = pd.DataFrame(index=st.index)
    for s in SLUGS:
        for a, b in (("fga", "FGA"), ("fgm", "FGM"), ("fg3m", "FG3M")):
            d[f"{a}_{s}"] = st[f"nba_pt_{s}__{b}"]
    for z in BBREF_ZONES:
        d[f"share_{z}"] = st[f"bbref_sh__pct_fga_{z}"]
        d[f"fg_{z}"] = st[f"bbref_sh__fg_pct_{z}"]
    for c in _KCOLS:
        d[c] = st[f"nba_trk__{c}"]
    return d.astype(float)


def player_inputs(df: pd.DataFrame):
    """Yield (PLAYER_ID, fga, fgm, fg3m, zone_share, zone_fg, trk) for players with zone and tracking data."""
    ok = df[_SH_COLS].notna().all(axis=1) & df[_KCOLS].notna().all(axis=1)
    for pid, r in df[ok].iterrows():
        fga = np.nan_to_num(r[[f"fga_{s}" for s in SLUGS]].to_numpy(float))
        # estimated stints for traded players can carry a few more makes than attempts: cap them
        fgm = np.minimum(np.nan_to_num(r[[f"fgm_{s}" for s in SLUGS]].to_numpy(float)), fga)
        fg3m = np.minimum(np.nan_to_num(r[[f"fg3m_{s}" for s in SLUGS]].to_numpy(float)), fgm)
        share = r[_SH_COLS].to_numpy(float)
        share = share / share.sum() if share.sum() > 0 else share
        yield pid, fga, fgm, fg3m, share, r[_FG_COLS].to_numpy(float), {c: float(r[c]) for c in _KCOLS}


def league_numbers(df: pd.DataFrame) -> dict:
    """
    League numbers for the season:
        cs3, pu3, cs2, pu2   makes per attempt by kind (tracking)
        fg3_rate             3PM per FGA in each play type
        fg_factor            each play type's 2P% over the 2P% its table zone mix gives at each player's zone FG%,
                             with 2PA from method (a): FGA - his makes there / his 3P% by kind. Covers what the
                             table gets wrong for the league and how a zone's FG% differs by play type (a cut
                             at the rim goes in more often than a drive at the rim).
    """
    ok = df[_SH_COLS].notna().all(axis=1) & df[_KCOLS].notna().all(axis=1)
    d = df[ok]
    lg = {k: d[f"{k[:2]}_FG{k[2]}M"].sum() / max(d[f"{k[:2]}_FG{k[2]}A"].sum(), 1)
          for k in ("cs3", "pu3", "cs2", "pu2")}
    lg["fg3_rate"] = np.array([d[f"fg3m_{s}"].sum() / max(d[f"fga_{s}"].sum(), 1) for s in SLUGS])
    two0, _ = _start_grid()
    made = np.zeros(len(SLUGS))
    expected = np.zeros(len(SLUGS))
    for _, fga, fgm, fg3m, _, zone_fg, trk in player_inputs(df):
        p3, p2kind = his_pcts(trk, lg)
        mk3 = split_3pm(fg3m, trk, p3)
        fg2m = np.maximum(fgm - fg3m, 0.0)
        a2 = np.clip(fga - (mk3 / np.clip(p3, 0.05, 1.0)).sum(axis=1), fg2m, fga)
        v = cell_values(cell_fg(zone_fg, p2kind), np.ones(len(SLUGS)))
        made += fg2m
        expected += a2 * (two0 * v).sum(axis=1)
    lg["fg_factor"] = np.divide(made, expected, out=np.ones_like(made), where=expected > 0)
    return lg


def estimate(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """
    Args:
        df: one row per player, index PLAYER_ID, with columns
            fga_{slug}, fgm_{slug}, fg3m_{slug} for each slug in SLUGS (NaN = no row),
            share_{z}, fg_{z} for z in BBREF_ZONES (Basketball-Reference),
            cs_FG2A ... pu_FG3M (NBA.com tracking).
    Returns {"att": DataFrame, "mk": DataFrame, "lg": dict}; att and mk are indexed by PLAYER_ID with
        columns (slug, zone) summed over cells into ZONES. Players without zone or tracking data are left out.
    """
    lg = league_numbers(df)
    idx = pd.MultiIndex.from_product([SLUGS, ZONES])
    zone_of_cell = np.zeros((len(CELLS), len(ZONES)))
    zone_of_cell[np.arange(len(CELLS)), CELL_ZONE] = 1.0
    ids, att_rows, mk_rows = [], [], []
    for pid, fga, fgm, fg3m, share, zone_fg, trk in player_inputs(df):
        att, mk = player_grid(fga, fgm, fg3m, share, zone_fg, trk, lg)
        ids.append(pid)
        att_rows.append((att @ zone_of_cell).ravel())
        mk_rows.append((mk @ zone_of_cell).ravel())
    index = pd.Index(ids, name=df.index.name)
    att = pd.DataFrame(att_rows, index=index, columns=idx)
    mk = pd.DataFrame(mk_rows, index=index, columns=idx)
    return {"att": att, "mk": mk, "lg": lg}


def context_table(est: dict[str, pd.DataFrame], groups: dict[str, list[str]], min_att: float = 0.0) -> pd.DataFrame:
    """
    Per context: share of its shots in each zone and eFG% in each zone.
    Columns "{ctx} {zone} shot share" (0-1) and "{ctx} {zone} eFG%" (0-1.5 scale like eFG%, NaN with no shots).
    """
    att, mk = est["att"], est["mk"]
    out = {}
    for ctx, slugs in groups.items():
        a = att.loc[:, slugs].T.groupby(level=1).sum().T.reindex(columns=ZONES)
        m = mk.loc[:, slugs].T.groupby(level=1).sum().T.reindex(columns=ZONES)
        tot = a.sum(axis=1)
        for z in ZONES:
            out[f"{ctx} {z} shot share"] = (a[z] / tot).where(tot > min_att)
            pts = m[z].clip(lower=0.0) * (1.5 if z == "3PT" else 1.0)
            out[f"{ctx} {z} eFG%"] = (pts / a[z]).where(a[z] > 1e-6)   # estimates are decimals: skip near-zero attempts
    return pd.DataFrame(out)
