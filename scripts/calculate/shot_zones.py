"""
scripts/calculate/shot_zones.py

Estimates where each player's shots in each play type came from: 0-3 ft, 3-10 ft, 10-16 ft, 16 ft to
the 3-point line, and 3PT. Used by build_season.py for the shot-zone columns by context (On-ball,
Off-ball, Partner, Space, Crash, Transition). Spec: docs/calculation_spec.md, "Shot zones by context".

NBA.com doesn't say which play type each shot came from. We know, for each player:
    by play type    FGA, FGM, and 3PM (from eFG%, see build_stage_season.add_fg3m)
    by zone         share of FGA and FG% in each of the five zones (NBA.com play-by-play and shot chart,
                    scripts/stage/shot_distances.py)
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
ZONE_KEYS = ["00_03", "03_10", "10_16", "16_xx", "fg3a"]             # same order as ZONES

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
# ISO, ball handler and misc never catch and shoot; post-ups catch and shoot twos (a pass out of the post
# and back), never threes. One table for every season, fitted on 2013-14 to 2025-26 by
# scripts/analysis/fit_starting_table.py (docs/starting_table_fit.md): the numbers that place the most
# assisted and unassisted makes in the right zones. We refit it each summer once the season ends.
ZONE_TABLE = {
    #                  0-3    3-10   10-16  16-3PT    cs2    cs3
    "iso":           ((0.277, 0.417, 0.147, 0.159), 0.000, 0.000),
    "prballhandler": ((0.507, 0.272, 0.113, 0.108), 0.000, 0.000),
    "postup":        ((0.191, 0.277, 0.515, 0.017), 0.168, 0.000),
    "misc":          ((0.561, 0.098, 0.132, 0.209), 0.000, 0.000),
    "prrollman":     ((0.567, 0.236, 0.098, 0.098), 0.400, 0.999),
    "handoff":       ((0.409, 0.472, 0.053, 0.067), 0.500, 0.093),
    "spotup":        ((0.373, 0.216, 0.172, 0.239), 0.475, 0.594),
    "offscreen":     ((0.439, 0.217, 0.136, 0.208), 0.332, 1.000),
    "cut":           ((0.854, 0.146, 0.000, 0.000), 0.000, 1.000),
    "offrebound":    ((0.822, 0.178, 0.000, 0.000), 0.000, 1.000),
    "transition":    ((0.640, 0.170, 0.124, 0.066), 0.129, 0.486),
}

RIM_ONLY = ["cut", "offrebound"]



# Shot descriptions as minimums (docs/filling_every_cell_plan.md, 3b). A description tells us which play
# types a shot can have come from, but not every shot from a play type is described, so each one sets a
# minimum: in each zone, his estimated shots in the play types a description allows are at least his shots
# with that description (attempts and makes separately). A shot takes the first row it matches. Words are
# matched in the play-by-play's shot type and descriptor, lower case, spaces and hyphens removed.
# "Running" and "cutting" count from DESC_LATE_FROM on (before, NBA.com described shots differently).
_ALL = set(SLUGS)
DESCRIPTION_RULES = [
    # (row, words, only for jumpers / not hooks, allowed play types)
    (1, ("tip", "putback"), None, {"offrebound"}),
    (2, ("running",), None, {"transition"}),                       # or the fast-break tag
    (3, ("cutting",), None, {"cut", "offscreen", "prrollman"}),
    (4, ("alleyoop",), None, _ALL - {"iso", "prballhandler", "postup", "spotup", "offrebound"}),
    (5, ("pullup",), None, _ALL - {"cut", "offrebound", "postup"}),
    (6, ("stepback",), None, _ALL - {"cut", "offrebound"}),
    (7, ("turnaround", "fadeaway"), "not hook", _ALL - {"cut", "offrebound"}),
    (8, ("hook",), None, _ALL - {"spotup", "handoff", "cut", "offscreen"}),
    (9, ("driving", "floating", "fingerroll", "reverse"), None, _ALL - {"offrebound"}),
]
DESC_ROWS = [r for r, *_ in DESCRIPTION_RULES]
DESC_LATE_FROM = "2015-16"


def description_row(text: pd.Series, qualifiers: pd.Series, season: str) -> np.ndarray:
    """Row of DESCRIPTION_RULES each shot takes (0 = no rule). text: shot type and descriptor."""
    t = text.fillna("").str.lower().str.replace(r"[\s\-]", "", regex=True)
    late = season >= DESC_LATE_FROM
    fast = qualifiers.fillna("").str.contains("fastbreak").to_numpy()
    row = np.zeros(len(t), dtype=int)
    for r, words, cond, _ in DESCRIPTION_RULES:
        if r in (2, 3) and not late:
            hit = fast if r == 2 else np.zeros(len(t), dtype=bool)
        else:
            hit = t.str.contains("|".join(words)).to_numpy()
            if r == 2:
                hit = hit | fast
            if cond == "not hook":
                hit = hit & ~t.str.contains("hook").to_numpy()
        row = np.where((row == 0) & hit, r, row)
    return row


def _rule_masks() -> dict[int, np.ndarray]:
    return {r: np.isin(SLUGS, list(allowed)) for r, _, _, allowed in DESCRIPTION_RULES}


def minimum_sets() -> list[tuple[np.ndarray, list[int]]]:
    """For each rule row: (play types it allows, rows whose allowed play types fall inside them). A
    set's minimum in a zone is the sum of those rows' shots there."""
    m = _rule_masks()
    return [(m[r], [q for q in DESC_ROWS if not (m[q] & ~m[r]).any()]) for r in DESC_ROWS]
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


def _lift(g: np.ndarray, mins: list, start: np.ndarray) -> np.ndarray:
    """
    Minimums from shot descriptions: each is (play types, cells of one zone, minimum). Where his shots in
    those play types and cells fall below it, raise them to it and take the difference from his other play
    types in the same cells, in proportion, so the zone's total stays the same.
    """
    for rmask, cmask, m in mins:
        blk = np.ix_(rmask, cmask)
        oth = np.ix_(~rmask, cmask)
        cur = g[blk].sum()
        rest = g[oth].sum()
        need = min(m - cur, rest)
        if need <= 1e-9:
            continue
        if cur > 0:
            g[blk] *= (cur + need) / cur
        else:
            st = start[blk]
            st = st if st.sum() > 0 else np.ones_like(st)
            g[blk] = st / st.sum() * need
        g[oth] *= (rest - need) / rest
    return g


def _rake(start: np.ndarray, rows: np.ndarray, hard: list, soft: list = (), mins: list = ()) -> np.ndarray:
    """
    Scale the grid in turn to match each margin, then the rows, for IPF_ITERS rounds; then the same with
    the hard margins only, so a soft margin that can't be met (his tracking split asks for catch-and-shoot
    shots his play types can't hold) doesn't pull the hard ones off. Ends on rows (exact).
    Each margin is (G, targets): G is cells x groups (from _group), targets one total per group.
    mins: minimums from shot descriptions (_lift), applied after the margins in each round.
    """
    g = start.astype(float).copy()
    for phase in (list(soft) + list(hard), list(hard)):
        if not phase and not mins:
            continue
        for _ in range(IPF_ITERS):
            for G, t in phase:
                cur = g.sum(axis=0) @ G
                f = np.divide(t, cur, out=np.ones_like(cur), where=cur > 0)
                g = g * (G @ f + (1.0 - G.sum(axis=1)))[None, :]
            g = _lift(g, mins, start)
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


_TWO_ZONE_CELLS = [[0], [1], [2, 3], [4, 5]]


def _mins(sets, m: np.ndarray, rows: np.ndarray, zone_tot: np.ndarray, zones: range, cells) -> list:
    """Minimum list for _lift/_rake from mins (sets x zones), each cut to what his play types and the zone
    can hold."""
    out = []
    for i, (smask, _) in enumerate(sets):
        for z in zones:
            want = m[i, z]
            if want <= 0:
                continue
            cap = min(rows[smask].sum(), zone_tot[z])
            if cap > 0:
                cmask = np.zeros(cells, dtype=bool)
                cmask[_TWO_ZONE_CELLS[z]] = True
                out.append((smask, cmask, min(want, cap)))
    return out


def player_grid(pt_fga, pt_fgm, pt_fg3m, zone_share, zone_fg, trk, lg, mins=None, info=None) -> tuple[np.ndarray, np.ndarray]:
    """
    One player's estimated attempts and makes, play type (SLUGS) x cell (CELLS).

    Args:
        pt_fga, pt_fgm, pt_fg3m: arrays over SLUGS (0 where no row).
        zone_share, zone_fg:     arrays over ZONE_KEYS (shares rescaled to sum to 1).
        trk:                     dict with cs_FG2A, cs_FG2M, cs_FG3A, cs_FG3M, pu_FG2A, pu_FG2M, pu_FG3A, pu_FG3M,
                                 and optionally "fg3a": his 3PA in each play type (Synergy, before camera tracking),
                                 which then sets each play type's threes in place of the estimate.
        lg:                      league numbers from league_numbers().
        mins:                    minimums from shot descriptions (player_inputs); None = none.
        info:                    dict; "short" and "short_shots" are increased by the minimums his estimate
                                 misses by more than half a shot (his play types or zones can't hold them).
    """
    sets = minimum_sets()
    if mins is None:
        mins = {"A": np.zeros((len(sets), len(ZONE_KEYS))), "M": np.zeros((len(sets), len(ZONE_KEYS)))}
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
        # A player who made every three he took (3P% of 1 on each kind) has no luck in estimate a, so
        # var_a is 0 and the blend is a alone (its limit); the division would give NaN there
        with np.errstate(divide="ignore", invalid="ignore"):
            a3 = (e["a"] / var_a + e["b"] / var_b) / (1 / var_a + 1 / var_b)
        a3 = np.where(var_a > 0, a3, e["a"])
        # cuts and putbacks: threes from his makes only (their twos say nothing about threes)
        a3 = np.where(rim_only, e["a"], a3)
        if trk.get("fg3a") is not None:            # his 3PA by play type are known: use them
            a3 = np.where(np.isfinite(trk["fg3a"]), trk["fg3a"], a3)
        # threes can't be fewer than his 3PM, or leave fewer twos than his 2PM; in total they match
        # his real 3PA (his 3PT share x his play-type FGA)
        lo, hi = pt_fg3m, np.maximum(pt_fga - pt_fg2m, pt_fg3m)
        a3 = np.clip(a3, lo, hi)
        if a3.sum() <= 0 and target3 > 0:
            # threes but no makes, and his twos leave no room by the blend: spread his 3PA by each
            # play type's league 3PM per FGA, or by FGA where the league has none
            w = pt_fga * lg["fg3_rate"] * ~rim_only
            a3 = w if w.sum() > 0 else pt_fga * ~rim_only
        min3 = []
        for i, (smask, _) in enumerate(sets):
            want = mins["A"][i, 4]
            if want > 0:
                cap = min(hi[smask].sum(), target3)
                min3.append((smask, min(want, cap)))
        for _ in range(10):
            a3 = np.clip(a3, lo, hi)
            if a3.sum() > 0 and abs(a3.sum() - target3) > 1e-6:
                a3 = a3 * target3 / a3.sum()
            # described threes: raise the play types they allow to the minimum, take it from the others
            for smask, m in min3:
                cur, rest = a3[smask].sum(), a3[~smask].sum()
                need = min(m - cur, rest)
                if need > 1e-9:
                    room = (hi - a3) * smask
                    a3 = a3 + (a3 * smask / cur * need if cur > 0 else room / max(room.sum(), 1e-12) * need)
                    a3[~smask] *= (rest - need) / rest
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

        mins_a = _mins(sets, mins["A"], a2, zone_a, range(4), 6)
        att[:, TWO_CELLS] = _rake(two0 * a2[:, None], a2, [(_ZONE2, zone_a)], [(_KIND2, kind_a)], mins_a)

        # makes: start from each cell's expected FG%, match his 2PM by play type and by zone
        zone_m = zone_a * zf
        if zone_m.sum() > 0 and m2.sum() > 0:
            zone_m *= m2.sum() / zone_m.sum()
            mins_m = _mins(sets, mins["M"], m2, zone_m, range(4), 6)
            g = _rake(att[:, TWO_CELLS] * v, m2, [(_ZONE2, zone_m)], (), mins_m)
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
    if info is not None:
        in_zone = [np.array(CELL_ZONE) == z for z in range(len(ZONES))]
        for stat, g in (("A", att), ("M", mk)):
            for i, (smask, _) in enumerate(sets):
                for z in range(len(ZONES) - (stat == "M")):     # made threes by play type are data
                    short = mins[stat][i, z] - g[np.ix_(smask, in_zone[z])].sum()
                    if short > 0.5:
                        info["short"] = info.get("short", 0) + 1
                        info["short_shots"] = info.get("short_shots", 0.0) + short
    return att, mk


_KCOLS = [f"{k}_{s}" for k in ("cs", "pu") for s in ("FG2A", "FG2M", "FG3A", "FG3M")]
_DESC_COLS = [f"desc_{r}_{z}_{s}" for r in DESC_ROWS for z in ZONE_KEYS for s in ("A", "M")]
_SH_COLS = [f"share_{z}" for z in ZONE_KEYS]
_FG_COLS = [f"fg_{z}" for z in ZONE_KEYS]


def zone_inputs(st: pd.DataFrame, d: pd.DataFrame) -> None:
    """share_{z} and fg_{z} into d from staging's nba_zone__FGA_{z} / FGM_{z} (NaN for players with none)."""
    fga = pd.DataFrame({z: st.get(f"nba_zone__FGA_{z}", pd.Series(np.nan, index=st.index)) for z in ZONE_KEYS})
    fgm = pd.DataFrame({z: st.get(f"nba_zone__FGM_{z}", pd.Series(np.nan, index=st.index)) for z in ZONE_KEYS})
    tot = fga.sum(axis=1, min_count=1)
    for z in ZONE_KEYS:
        d[f"share_{z}"] = (fga[z] / tot).where(tot > 0)
        d[f"fg_{z}"] = (fgm[z] / fga[z]).where(fga[z] > 0)
    for c in _DESC_COLS:
        d[c] = st.get(f"nba_desc__{c[5:]}", pd.Series(0.0, index=st.index)).fillna(0.0)


def inputs_from_staging(st: pd.DataFrame) -> pd.DataFrame:
    """estimate() input columns from a staging DataFrame indexed by PLAYER_ID (one row per player)."""
    d = pd.DataFrame(index=st.index)
    for s in SLUGS:
        for a, b in (("fga", "FGA"), ("fgm", "FGM"), ("fg3m", "FG3M")):
            d[f"{a}_{s}"] = st[f"nba_pt_{s}__{b}"]
    zone_inputs(st, d)
    for c in _KCOLS:
        d[c] = st[f"nba_trk__{c}"]
    return d.astype(float)


def player_inputs(df: pd.DataFrame):
    """Yield (PLAYER_ID, fga, fgm, fg3m, zone_share, zone_fg, trk, mins) for players with zone and tracking
    data. mins: {"A": attempts, "M": makes}, each sets x zones (minimum_sets order, ZONE_KEYS): his shots
    whose description allows only that set's play types (or fewer)."""
    ok = df[_SH_COLS].notna().all(axis=1) & df[_KCOLS].notna().all(axis=1)
    sets = minimum_sets()
    has_desc = all(c in df.columns for c in _DESC_COLS)
    has_fg3a = all(f"fg3a_{s}" in df.columns for s in SLUGS)
    for pid, r in df[ok].iterrows():
        mins = {}
        for stat in ("A", "M"):
            by_row = {q: np.array([float(r[f"desc_{q}_{z}_{stat}"]) if has_desc else 0.0 for z in ZONE_KEYS])
                      for q in DESC_ROWS}
            mins[stat] = np.array([sum(by_row[q] for q in rows) for _, rows in sets])
        fga = np.nan_to_num(r[[f"fga_{s}" for s in SLUGS]].to_numpy(float))
        # estimated stints for traded players can carry a few more makes than attempts: cap them
        fgm = np.minimum(np.nan_to_num(r[[f"fgm_{s}" for s in SLUGS]].to_numpy(float)), fga)
        fg3m = np.minimum(np.nan_to_num(r[[f"fg3m_{s}" for s in SLUGS]].to_numpy(float)), fgm)
        share = r[_SH_COLS].to_numpy(float)
        share = share / share.sum() if share.sum() > 0 else share
        trk = {c: float(r[c]) for c in _KCOLS}
        if has_fg3a:
            trk["fg3a"] = r[[f"fg3a_{s}" for s in SLUGS]].to_numpy(float)
        yield pid, fga, fgm, fg3m, share, r[_FG_COLS].to_numpy(float), trk, mins


# League makes per attempt on each kind of jump shot, for seasons before camera tracking: 2013-14's, the
# first season with tracking (2013-14 to 2025-26 they change by no more than 0.05)
EARLY_RATES = {"cs3": 0.373, "pu3": 0.316, "cs2": 0.416, "pu2": 0.389}


def typical_tracking(df: pd.DataFrame, rates: dict = EARLY_RATES) -> pd.DataFrame:
    """
    Catch-and-shoot / pull-up counts for seasons before camera tracking: what's typical for his play types.
    His threes (3PA by play type, fg3a_{slug}, or else his 3PM by play type) and his two-point jumpers (10 ft
    and out, from his zones) are split by each play type's catch-and-shoot share in ZONE_TABLE; his makes
    by the league's percentage on each kind (rates: cs3, pu3, cs2, pu2). Returns df's cs_/pu_ columns.
    """
    fga = pd.DataFrame({s: df[f"fga_{s}"] for s in SLUGS}).fillna(0.0)
    fg3m = pd.DataFrame({s: df[f"fg3m_{s}"] for s in SLUGS}).fillna(0.0)
    has3a = all(f"fg3a_{s}" in df.columns for s in SLUGS)
    w3 = pd.DataFrame({s: df[f"fg3a_{s}"] for s in SLUGS}).fillna(0.0) if has3a else fg3m
    cs3 = pd.Series({s: ZONE_TABLE[s][2] for s in SLUGS})
    cs2 = pd.Series({s: ZONE_TABLE[s][1] for s in SLUGS})
    jump = pd.Series({s: ZONE_TABLE[s][0][2] + ZONE_TABLE[s][0][3] for s in SLUGS})
    tot = fga.sum(axis=1)
    sh = {z: df[f"share_{z}"].fillna(0.0) for z in ZONE_KEYS}
    fg = {z: df[f"fg_{z}"].fillna(0.0) for z in ZONE_KEYS}
    a3, m3 = sh["fg3a"] * tot, sh["fg3a"] * fg["fg3a"] * tot
    j_a = (sh["10_16"] + sh["16_xx"]) * tot
    j_m = (sh["10_16"] * fg["10_16"] + sh["16_xx"] * fg["16_xx"]) * tot
    f3 = ((w3 * cs3).sum(axis=1) / w3.sum(axis=1).where(w3.sum(axis=1) > 0)).fillna(0.5)
    two = (fga - (w3 if has3a else fg3m / 0.35)).clip(lower=0.0) * jump
    f2 = ((two * cs2).sum(axis=1) / two.sum(axis=1).where(two.sum(axis=1) > 0)).fillna(0.15)
    out = pd.DataFrame(index=df.index)
    for k, a, m, f, (rc, rp) in (("3", a3, m3, f3, (rates["cs3"], rates["pu3"])),
                                 ("2", j_a, j_m, f2, (rates["cs2"], rates["pu2"]))):
        ca, pa = a * f, a * (1 - f)
        wc, wp = ca * rc, pa * rp
        cm = (m * wc / (wc + wp).where(wc + wp > 0)).fillna(0.0)
        out[f"cs_FG{k}A"], out[f"pu_FG{k}A"] = ca, pa
        out[f"cs_FG{k}M"], out[f"pu_FG{k}M"] = cm, m - cm
    return out[_KCOLS]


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
    for _, fga, fgm, fg3m, _, zone_fg, trk, _ in player_inputs(df):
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
            share_{z}, fg_{z} for z in ZONE_KEYS (NBA.com, zone_inputs),
            cs_FG2A ... pu_FG3M (NBA.com tracking).
    Returns {"att": DataFrame, "mk": DataFrame, "cs": DataFrame, "cs_mk": DataFrame, "lg": dict, "short": int,
        "short_shots": float};
        att and mk are indexed by PLAYER_ID with columns (slug, zone) summed over cells into ZONES; cs and
        cs_mk are the catch-and-shoot part of att and mk, same layout (0 in 0-3 ft and 3-10 ft). Players without zone or
        tracking data are left out. short, short_shots: description minimums the estimate misses by more than
        half a shot (a player's play types or zones can't hold them), and by how many shots in all.
    """
    lg = league_numbers(df)
    idx = pd.MultiIndex.from_product([SLUGS, ZONES])
    zone_of_cell = np.zeros((len(CELLS), len(ZONES)))
    zone_of_cell[np.arange(len(CELLS)), CELL_ZONE] = 1.0
    cs_of_cell = zone_of_cell * np.array([c.endswith(" cs") for c in CELLS])[:, None]
    ids, att_rows, mk_rows, cs_rows, csm_rows = [], [], [], [], []
    info = {"short": 0, "short_shots": 0.0}
    for pid, fga, fgm, fg3m, share, zone_fg, trk, mins in player_inputs(df):
        att, mk = player_grid(fga, fgm, fg3m, share, zone_fg, trk, lg, mins, info)
        ids.append(pid)
        att_rows.append((att @ zone_of_cell).ravel())
        mk_rows.append((mk @ zone_of_cell).ravel())
        cs_rows.append((att @ cs_of_cell).ravel())
        csm_rows.append((mk @ cs_of_cell).ravel())
    index = pd.Index(ids, name=df.index.name)
    att = pd.DataFrame(att_rows, index=index, columns=idx)
    mk = pd.DataFrame(mk_rows, index=index, columns=idx)
    cs = pd.DataFrame(cs_rows, index=index, columns=idx)
    cs_mk = pd.DataFrame(csm_rows, index=index, columns=idx)
    return {"att": att, "mk": mk, "cs": cs, "cs_mk": cs_mk, "lg": lg, "short": info["short"],
            "short_shots": info["short_shots"]}


# Roll/Pop shown as two play types (calculated as one): rolls are its shots inside 10 ft and its 10-16 ft
# shots off the dribble or on the move (a short roll into a floater or pull-up); pops are its shots from
# 16 ft out and its 10-16 ft catch-and-shoot jumpers (a short pop to the elbow).
ROLL, POP = "roll", "pop"


def split_roll_pop(est: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """est with columns (roll, zone) and (pop, zone) added to att, mk, cs and cs_mk; prrollman is kept."""
    out = dict(est)
    zone_part = {"0-3 ft": "roll", "3-10 ft": "roll", "10-16 ft": "both", "16 ft-3PT": "pop", "3PT": "pop"}
    for key in ("att", "mk", "cs", "cs_mk"):
        t = est[key]
        tot = est["att" if key in ("att", "cs") else "mk"]["prrollman"]
        csk = est["cs" if key in ("att", "cs") else "cs_mk"]["prrollman"]
        src = t["prrollman"]
        roll, pop = {}, {}
        for z in ZONES:
            part = zone_part[z]
            if part == "roll":
                roll[z], pop[z] = src[z], src[z] * 0.0
            elif part == "pop":
                roll[z], pop[z] = src[z] * 0.0, src[z]
            elif key in ("att", "mk"):
                roll[z], pop[z] = (tot[z] - csk[z]).clip(lower=0.0), csk[z]
            else:
                roll[z], pop[z] = src[z] * 0.0, src[z]      # catch-and-shoot 10-16 ft shots are pops
        add = pd.concat({ROLL: pd.DataFrame(roll), POP: pd.DataFrame(pop)}, axis=1)
        out[key] = pd.concat([t, add], axis=1)
    return out


def context_table(est: dict[str, pd.DataFrame], groups: dict[str, list[str]], min_att: float = 0.0,
                  min_zone_att: float = 1e-6) -> pd.DataFrame:
    """
    Per context (or play type: a group of one): its shots, share of its shots, eFG% and catch-and-shoot
    share in each zone.
    Columns "{ctx} {zone} FGA", "{ctx} {zone} shot share" (0-1), "{ctx} {zone} eFG%" (0-1.5 scale like
    eFG%, NaN under min_zone_att estimated attempts in the zone) and "{ctx} {zone} catch-and-shoot share"
    (0-1, same rule).
    """
    att, mk, cs = est["att"], est["mk"], est["cs"]
    out = {}
    for ctx, slugs in groups.items():
        a = att.loc[:, slugs].T.groupby(level=1).sum().T.reindex(columns=ZONES)
        m = mk.loc[:, slugs].T.groupby(level=1).sum().T.reindex(columns=ZONES)
        c = cs.loc[:, slugs].T.groupby(level=1).sum().T.reindex(columns=ZONES)
        tot = a.sum(axis=1)
        ok = a.ge(max(min_zone_att, 1e-6))          # estimates are decimals: never near-zero attempts
        for z in ZONES:
            out[f"{ctx} {z} FGA"] = a[z]
            out[f"{ctx} {z} shot share"] = (a[z] / tot).where(tot > min_att)
            pts = m[z].clip(lower=0.0) * (1.5 if z == "3PT" else 1.0)
            out[f"{ctx} {z} eFG%"] = (pts / a[z]).where(ok[z])
            out[f"{ctx} {z} catch-and-shoot share"] = (c[z] / a[z]).clip(0.0, 1.0).where(ok[z])
    return pd.DataFrame(out)
