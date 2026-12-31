"""
Part C. Season files: each season's CSV (assets/data/season) and shot chart file (assets/data/shot-chart).
Checks the file as published: its shape, blanks where there's no data, every sum, every rate, the league
netting to zero, shot zones, the box score and ranges. Regular seasons: the title baseline's file too
(title_checks.py).
"""

import os

import numpy as np
import pandas as pd

import scripts.calculate.build_season as bs
import scripts.calculate.shot_zones as sz

from .core import N_CHART_COLS, N_COLS, POSS_MIN, Season, chart_csv, check, num, season_csv, staging

P = "C"
TOL = 0.01          # sums, per game
RATE_TOL = 0.02     # per 36 and per 75 against per game
RORTG_TOL = 0.1

FLAGS = [
    "Has data? All", "Has data? Any category",
    "Has data? ISO", "Has data? PNRBH", "Has data? Post-Up", "Has data? Misc",
    "Has data? On-ball", "Has data? Passing",
    "Has data? Roll and Pop", "Has data? Handoff",
    "Has data? Spot-Up", "Has data? Off Screen", "Has data? Off-ball: Space",
    "Has data? Open Rim", "Has data? Putbacks", "Has data? Off-ball: Crash",
    "Has data? Off-ball: Connect", "Has data? Transition",
]
CATS = ["On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect", "Transition"]
CONTEXTS = {"On-ball": "Has data? On-ball", "Off-ball: Space": "Has data? Off-ball: Space",
            "Off-ball: Crash": "Has data? Off-ball: Crash", "Transition": "Has data? Transition"}
OFFB_PARTS = ["Off-ball: Space", "Off-ball: Crash"]
PARTS = {"On-ball": ["On-ball Scoring", "On-ball Playmaking"],
         "Transition": ["Transition Scoring", "Transition Playmaking"]}
PLAYTYPE_GROUPS = {"On-ball": ["ISO", "PnR ball handler", "Post-up", "Misc"],
                   "Off-ball: Space": ["Spot-up", "Off-screen", "Handoff", "Pop"],
                   "Off-ball: Crash": ["Cut", "Putbacks", "Roll"]}
PLAYTYPE_GROUPS["Off-ball"] = PLAYTYPE_GROUPS["Off-ball: Space"] + PLAYTYPE_GROUPS["Off-ball: Crash"]
CHART_KEYS = ["Player", "Year", "Season type", "Tm"]

# Two real players of the same name in one season
KNOWN_DUPES = {"2007-08": {"Marcus Williams"}, "2008-09": {"Marcus Williams"},
               "2012-13": {"Chris Johnson"}, "2013-14": {"Tony Mitchell"}}
# NBA.com lists Tyson Chandler's one 2019-20 playoff game with 0 minutes
KNOWN_NO_MINUTES = {"2019-20 Playoffs": {"Tyson Chandler"}}


def run(seasons: list[Season]):
    for s in seasons:
        if not os.path.exists(s.csv_path):
            check(P, f"{s.key}: season CSV exists", False, s.csv_path)
            continue
        df = season_csv(s)
        shape(s, df)
        blanks(s, df)
        sums(s, df)
        rates(s, df)
        nets_to_zero(s, df)
        zones(s, df)
        box_score(s, df)
        ranges(s, df)
        shot_chart(s, df)
        if not s.playoffs:
            from . import title_checks
            title_checks.season(s)


# ── helpers ────────────────────────────────────────────────────────────────────────────────────────────

def flag(df, col) -> pd.Series:
    return (df[col] == "True") if col in df.columns else pd.Series(False, index=df.index)


def sum_gaps(df, mask, lhs, rhs, fill=True, tol=TOL) -> list[str]:
    """Rows (within mask) where lhs differs from the sum of rhs by more than tol."""
    if lhs not in df.columns:
        return [f"column missing: {lhs}"]
    miss = [c for c in rhs if c not in df.columns]
    if miss:
        return [f"columns missing: {miss}"]
    a = num(df, lhs)
    b = sum(num(df, c).fillna(0.0) if fill else num(df, c) for c in rhs)
    err = (a - b).abs()
    bad = mask & a.notna() & b.notna() & (err > tol)
    return [f"{p}: {lhs} {x:.3f}, sum of {' + '.join(rhs)} {y:.3f}"
            for p, x, y in zip(df.loc[bad, "Player"], a[bad], b[bad])]


# ── shape ──────────────────────────────────────────────────────────────────────────────────────────────

def shape(s, df):
    check(P, f"{s.key}: {N_COLS} columns", len(df.columns) == N_COLS, f"got {len(df.columns)}")
    dup = set(df.loc[df["Player"].duplicated(keep=False), "Player"]) - KNOWN_DUPES.get(s.season, set())
    check(P, f"{s.key}: one row per player", not dup, sorted(dup))
    nan = [c for c in df.columns if ((df[c] == "nan") | (df[c] == "NaN")).any()]
    check(P, f"{s.key}: no literal 'nan' cells", not nan, [f"column {c}" for c in nan])
    bad = sorted(set(df["Year"]) - {s.season}) + sorted(set(df["Season type"]) - {s.type})
    check(P, f"{s.key}: Year = {s.season} and Season type = {s.type} in every row", not bad,
          [f"found {v!r}" for v in bad])
    # Teams: every team he played for, in order ("CHI/SAC"), the last being Tm; one team in a playoffs
    teams = df["Teams"].str.split("/") if "Teams" in df.columns else pd.Series([[]] * len(df), index=df.index)
    known = set(df["Tm"])
    odd = [not t or t[-1] != tm or len(set(t)) != len(t) or not set(t) <= known or (s.playoffs and len(t) > 1)
           for t, tm in zip(teams, df["Tm"])]
    check(P, f"{s.key}: Teams lists each player's teams, ending with Tm" + ("; one team each" if s.playoffs else ""),
          not any(odd), [f"{p}: Tm {tm}, Teams {'/'.join(t)!r}" for p, tm, t, o in zip(df["Player"], df["Tm"], teams, odd) if o])
    lines = []
    for col in ("Games", "Minutes"):
        v = num(df, col)
        b = (v.isna() | (v <= 0)) & ~df["Player"].isin(KNOWN_NO_MINUTES.get(s.key, set()))
        lines += [f"{p}: {col} {df.at[i, col]!r}" for i, p in df.loc[b, "Player"].items()]
    v = num(df, "Possessions")
    b = (df["Possessions"] != "") & (v.isna() | (v <= 0))   # blank: no play-by-play possessions
    lines += [f"{p}: Possessions {df.at[i, 'Possessions']!r}" for i, p in df.loc[b, "Player"].items()]
    check(P, f"{s.key}: Games and Minutes above 0; Possessions above 0 or blank", not lines, lines)
    lines = []
    for col in FLAGS:
        if col not in df.columns:
            lines.append(f"{col}: column missing")
        else:
            odd = sorted(set(df[col]) - {"True", "False", ""})
            if odd:
                lines.append(f"{col}: values {odd[:5]}")
    check(P, f"{s.key}: 'Has data?' columns hold True, False or blank", not lines, lines)


# ── blanks ─────────────────────────────────────────────────────────────────────────────────────────────

def blanks(s, df):
    """Where a context has no data, its numbers are blank (not 0)."""
    lines = []

    def need_blank(mask, cols, why):
        for c in cols:
            if c in df.columns:
                nb = mask & (df[c] != "")
                if nb.any():
                    lines.append(f"{c} filled for {int(nb.sum())} players with {why}, e.g. "
                                 f"{df.loc[nb, 'Player'].head(3).tolist()}")

    for c in CATS:
        has = f"Has data? {c}"
        if has in df.columns:
            need_blank(df[has] == "False", [f"{c} PC/g", f"{c} Plays/g", f"{c} rPC/g", f"{c} rORTG"],
                       f"{has} False")
    for c, has in CONTEXTS.items():
        need_blank(df[has] == "False", [f"{c} Points/g", f"{c} Turnovers/g", f"{c} eFG%",
                                        f"{c} 3PT shot share", f"{c} TS%"], f"{has} False")
    need_blank(df["Has data? Any category"] == "False",
               ["Total PC/g", "Total Plays/g", "Total rPC/g", "Scoring rPC/g", "Playmaking rPC/g"],
               "no data in any category")
    check(P, f"{s.key}: blank where the context has no data", not lines, lines)

    # "All" means every category (Passing isn't one: a player can have every category and no passes)
    all_true = df["Has data? All"] == "True"
    lines = [f"{p}: All True but {c} not" for c in ["Has data? On-ball", "Has data? Off-ball: Space",
                                                     "Has data? Off-ball: Crash", "Has data? Transition"]
             for p in df.loc[all_true & (df[c] != "True"), "Player"]]
    check(P, f"{s.key}: 'Has data? All' True only with every category True", not lines, lines)


# ── sums ───────────────────────────────────────────────────────────────────────────────────────────────

def sums(s, df):
    every = pd.Series(True, index=df.index)
    ob, sp, cr, tr = (flag(df, f"Has data? {c}") for c in ("On-ball", "Off-ball: Space", "Off-ball: Crash",
                                                            "Transition"))
    # Rows with partial data (e.g. passing but no on-ball) have parts in Total but blank in the context
    # columns, so each sum is checked where all its parts have data
    groups = [
        ("Total = its five categories (PC, plays, rPC)", ob & sp & cr & tr,
         [(f"Total {m}", [f"{c} {m}" for c in CATS]) for m in ("PC/g", "Plays/g", "rPC/g")]),
        ("Half court = On-ball + Space + Crash + Connect (PC, plays, rPC)", ob & sp & cr,
         [(f"Half court {m}", [f"{c} {m}" for c in CATS[:4]]) for m in ("PC/g", "Plays/g", "rPC/g")]),
        ("Off-ball = Space + Crash + Connect (PC, plays, rPC)", sp & cr,
         [(f"Off-ball {m}", [f"{c} {m}" for c in CATS[1:4]]) for m in ("PC/g", "Plays/g", "rPC/g")]),
        ("Total rPC = Scoring + Playmaking", every,
         [("Total rPC/g", ["Scoring rPC/g", "Playmaking rPC/g"])]),
        ("On-ball rPC = its scoring + playmaking", ob,
         [("On-ball rPC/g", ["On-ball Scoring rPC/g", "On-ball Playmaking rPC/g"])]),
        ("Playmaking = on-ball + connective + transition passing (PC, rPC)", every,
         [(f"Playmaking {m}", [f"On-ball Playmaking {m}", f"Off-ball: Connect {m}", f"Transition Playmaking {m}"])
          for m in ("PC/g", "rPC/g")]),
        ("Creation usage: Total = Scoring + Playmaking; Off-ball = Space + Crash + Connect", every,
         [("Total creation usage", ["Scoring creation usage", "Playmaking creation usage"]),
          ("Off-ball creation usage", [f"{c} creation usage" for c in CATS[1:4]])]),
        ("Off-ball Points = Space + Crash; Turnovers add Connect's bad passes", every,
         [("Off-ball Points/g", [f"{c} Points/g" for c in OFFB_PARTS]),
          ("Off-ball Turnovers/g", [f"{c} Turnovers/g" for c in OFFB_PARTS + ["Off-ball: Connect"]])]),
    ]
    for name, mask, pairs in groups:
        lines = [ln for lhs, rhs in pairs for ln in sum_gaps(df, mask, lhs, rhs)]
        check(P, f"{s.key}: {name}", not lines, lines)
    # On-ball and Transition parts: PC, rPC and creation usage (both parts shown)
    lines = [ln for ctx, parts in PARTS.items() for m in ("PC/g", "rPC/g", "creation usage")
             for ln in sum_gaps(df, every, f"{ctx} {m}", [f"{p} {m}" for p in parts], fill=False)]
    check(P, f"{s.key}: On-ball and Transition = their scoring + playmaking parts (PC, rPC, creation usage)",
          not lines, lines)


# ── rates ──────────────────────────────────────────────────────────────────────────────────────────────

RATE_GROUPS = [  # (prefix, its 'Has data?' column)
    ("On-ball", "Has data? On-ball"), ("Off-ball: Space", "Has data? Off-ball: Space"),
    ("Off-ball: Crash", "Has data? Off-ball: Crash"), ("Off-ball: Connect", "Has data? Off-ball: Connect"),
    ("Transition", "Has data? Transition"), ("Total", "Has data? Any category"),
    ("Half court", "Has data? On-ball"), ("Off-ball", "Has data? Off-ball: Space"),
    ("Scoring", "Has data? Any category"), ("Playmaking", "Has data? Passing"),
]
BOX_STATS = {"Points": list(CONTEXTS) + ["Off-ball"],
             "Turnovers": list(CONTEXTS) + ["Off-ball", "Off-ball: Connect"],
             "Assists": ["On-ball", "Off-ball: Connect", "Off-ball", "Transition"]}


def rates(s, df):
    gp, mins, poss = num(df, "Games"), num(df, "Minutes"), num(df, "Possessions")
    q = poss >= POSS_MIN
    per = []    # per 36 and per 75
    rortg = []
    for prefix, has in RATE_GROUPS:
        gate = q & flag(df, has)
        pg = num(df, f"{prefix} rPC/g")
        for rate, div in (("36", mins / 36), ("75", poss / 75)):
            per += _rate_gaps(df, gate, pg, gp, div, f"{prefix} rPC/{rate}")
        plays = num(df, f"{prefix} Plays/g")
        got = num(df, f"{prefix} rORTG")
        exp = 100 * pg / plays.replace(0, np.nan)
        bad = gate & got.notna() & exp.notna() & ((got - exp).abs() > RORTG_TOL)
        rortg += [f"{p}: {prefix} rORTG {g:.2f}, 100 x rPC/plays {e:.2f}"
                  for p, g, e in zip(df.loc[bad, "Player"], got[bad], exp[bad])]
    for stat, ctxs in BOX_STATS.items():
        for c in ctxs:
            pg = num(df, f"{c} {stat}/g")
            for rate, div in (("36", mins / 36), ("75", poss / 75)):
                per += _rate_gaps(df, q, pg, gp, div, f"{c} {stat}/{rate}")
    check(P, f"{s.key}: per-36 and per-75 columns match per game (Poss >= {POSS_MIN})", not per, per)
    # The parts' rORTG: plays from creation usage x possessions
    for parts in PARTS.values():
        for p in parts:
            plays = num(df, f"{p} creation usage") / 100 * poss
            exp = 100 * num(df, f"{p} rPC/g") * gp / plays
            got = num(df, f"{p} rORTG")
            bad = got.notna() & ((got - exp).abs() > 0.01)
            rortg += [f"{n}: {p} rORTG {g:.2f}, 100 x rPC/plays {e:.2f}"
                      for n, g, e in zip(df.loc[bad, "Player"], got[bad], exp[bad])]
    check(P, f"{s.key}: rORTG = 100 x rPC / plays", not rortg, rortg)

    # rORTG blank under MIN_PLAYS_RORTG plays: with almost no plays, rPC per 100 plays ran to 1e93
    lines = []
    for col in [c for c in df.columns if c.endswith(" rORTG")]:
        prefix = col[:-len(" rORTG")]
        if f"{prefix} Plays/g" in df.columns:
            plays = num(df, f"{prefix} Plays/g") * gp
        elif f"{prefix} creation usage" in df.columns:
            plays = num(df, f"{prefix} creation usage") / 100 * poss
        else:
            continue
        bad = num(df, col).notna() & (plays < bs.MIN_PLAYS_RORTG - 0.01)
        lines += [f"{p}: {col} shown on {n:.1f} plays" for p, n in zip(df.loc[bad, "Player"], plays[bad])]
    check(P, f"{s.key}: rORTG blank under {bs.MIN_PLAYS_RORTG:.0f} plays", not lines, lines)


def _rate_gaps(df, gate, pg, gp, div, col):
    if col not in df.columns:
        return []
    rv = num(df, col)
    exp = pg * gp / div.clip(lower=1e-9)
    bad = gate & pg.notna() & rv.notna() & ((exp - rv).abs() > RATE_TOL)
    return [f"{p}: {col} {r:.3f}, from per game {e:.3f}" for p, r, e in zip(df.loc[bad, "Player"], rv[bad], exp[bad])]


# ── league nets to zero ────────────────────────────────────────────────────────────────────────────────

def nets_to_zero(s, df):
    """League rPC nets to zero in each category: each play type is judged against its own league average,
    on-ball plays against the on-ball average, padded passing against the league's padded passing. Space and
    Crash together: Roll/Pop is judged as one play type and shown as rolls in Crash and pops in Space."""
    g = num(df, "Games")
    team_games = 30 * g.max() if not s.playoffs else float(g.groupby(df["Tm"]).max().sum())
    lines = []
    for cats in (("Off-ball: Space", "Off-ball: Crash"), ("Off-ball: Connect",), ("Transition",), ("On-ball",)):
        v = sum(float((num(df, f"{c} rPC/g") * g).sum()) for c in cats) / team_games
        if abs(v) > 0.01:
            lines.append(f"{' + '.join(cats)}: {v:+.3f} rPC per team game")
    check(P, f"{s.key}: league rPC nets to zero in each category (within 0.01 per team game)", not lines, lines)


# ── shot zones ─────────────────────────────────────────────────────────────────────────────────────────

def zones(s, df):
    lines = []
    for c in list(CONTEXTS) + ["Off-ball", "Total"]:
        tot = sum(num(df, f"{c} {z} shot share") for z in sz.ZONES)
        bad = tot.notna() & ((tot - 100).abs() > 0.5)
        lines += [f"{p}: {c} zone shares add up to {t:.2f}" for p, t in zip(df.loc[bad, "Player"], tot[bad])]
    check(P, f"{s.key}: zone shot shares add up to 100", not lines, lines)

    poss = num(df, "Possessions")
    has_shots = num(df, "On-ball eFG%").notna() & (poss >= POSS_MIN)
    if s.season >= "2013-14":
        miss = has_shots & num(df, "On-ball 3PT shot share").isna()
        check(P, f"{s.key}: zone columns filled for players with on-ball shots (Poss >= {POSS_MIN})",
              not miss.any(), df.loc[miss, "Player"].tolist())
    else:
        # Before camera tracking only Total zones are published
        miss = has_shots & num(df, "Total 3PT shot share").isna()
        check(P, f"{s.key}: Total zone columns filled for players with shots (Poss >= {POSS_MIN})",
              not miss.any(), df.loc[miss, "Player"].tolist())
        ctx = [c for c in df.columns if c.endswith(("shot share", "ft eFG%", "3PT eFG%")) and not c.startswith("Total ")]
        n = {c: int(num(df, c).notna().sum()) for c in ctx}
        check(P, f"{s.key}: no on-ball or off-ball zone columns (before camera tracking)", not any(n.values()),
              [f"{c}: {k} values" for c, k in n.items() if k])


# ── box score ──────────────────────────────────────────────────────────────────────────────────────────

def box_score(s, df):
    """His contexts add up to his NBA.com box score."""
    if not os.path.exists(s.staging_path):
        return
    st = staging(s).dropna(subset=["PLAYER_ID", "Player"]).drop_duplicates("PLAYER_ID")
    st = st.drop_duplicates("Player", keep=False).set_index("Player")
    gp = num(df, "Games")
    known = df["Player"].isin(st.index)

    # Points: his context Points add up to his box-score points
    ctx = sum(num(df, f"{c} Points/g").fillna(0) for c in ["On-ball", "Off-ball", "Transition"]) * gp
    box = df["Player"].map(st["nba_trad__PTS"].astype(float))
    has_pt = df["Player"].map(st["nba_pt_spotup__POSS"].notna()).fillna(False).astype(bool)
    bad = known & has_pt & ((ctx - box).abs() > 1.5)
    check(P, f"{s.key}: each player's context Points add up to his box-score points (within 1.5)", not bad.any(),
          [f"{p}: contexts {a:.1f}, box score {b:.0f}" for p, a, b in zip(df.loc[bad, "Player"], ctx[bad], box[bad])])

    # Assists: On-ball + Connect + Transition = his box-score assists (NBA.com's passing dashboard differs from
    # the box score by a few for some players, 2013-14 on). Where one of the three has no data, his assists
    # there aren't shown, so only players with all three are checked
    if "nba_trad__AST" in st.columns:
        has = flag(df, "Has data? On-ball") & flag(df, "Has data? Transition") & flag(df, "Has data? Off-ball: Connect")
        a = sum(num(df, f"{c} Assists/g").fillna(0) for c in ["On-ball", "Off-ball: Connect", "Transition"]) * gp
        nba = df["Player"].map(st["nba_trad__AST"].astype(float))
        bad = known & has & nba.notna() & ((a - nba).abs() > 0.5)
        check(P, f"{s.key}: On-ball + Connect + Transition Assists = his box-score assists (within 0.5)",
              not bad.any(),
              [f"{p}: contexts {x:.1f}, NBA.com {y:.0f}" for p, x, y in zip(df.loc[bad, "Player"], a[bad], nba[bad])])

    # League: points, assists and turnovers over all contexts against the box score (1,500+ minutes)
    big = known & (num(df, "Minutes") >= 1500)
    if big.sum() >= 20:
        lines = []
        for stat, col, lo, hi in (("Points", "nba_trad__PTS", 0.999, 1.001), ("Assists", "nba_trad__AST", 0.99, 1.01),
                                  ("Turnovers", "nba_trad__TOV", 0.95, 1.05)):
            tot = (sum(num(df, f"{c} {stat}/g").fillna(0) for c in ["On-ball", "Off-ball", "Transition"]) * gp)[big]
            ratio = float(tot.sum() / df.loc[big, "Player"].map(st[col].astype(float)).sum())
            if not lo <= ratio <= hi:
                lines.append(f"{stat}: contexts / box score = {ratio:.4f}, outside [{lo}, {hi}]")
        check(P, f"{s.key}: league points, assists, turnovers over contexts match the box score (1,500+ min)",
              not lines, lines)


# ── ranges ─────────────────────────────────────────────────────────────────────────────────────────────

def ranges(s, df):
    poss = num(df, "Possessions")
    gp = num(df, "Games")

    def out_of(cols, lo, hi):
        lines = []
        for c in cols:
            v = num(df, c)
            bad = (v < lo) | (v > hi)
            lines += [f"{p}: {c} {x:.2f}" for p, x in zip(df.loc[bad, "Player"], v[bad])]
        return lines

    lines = (out_of([c for c in df.columns if c.endswith(" shot share")] + ["Transition playmaking ratio"], 0, 100.0001)
             + out_of([c for c in df.columns if c.endswith((" eFG%", " TS%"))], 0, 150.0001)
             + out_of([c for c in df.columns if c.endswith(("Points/g", "Assists/g", "Turnovers/g"))], -1e-9, 1e9))
    check(P, f"{s.key}: shares in [0, 100], eFG% and TS% in [0, 150], points/assists/turnovers not negative",
          not lines, lines)

    # rORTG never beyond 300 when shown (On-ball: the volume charge on 10-25 on-ball plays reaches about -390,
    # Anthony Tolliver 2015-16)
    lines = []
    for c in [c for c in df.columns if c.endswith(" rORTG")]:
        lim = 500 if c == "On-ball rORTG" else 300
        v = num(df, c)
        lines += [f"{p}: {c} {x:.1f}" for p, x in zip(df.loc[v.abs() > lim, "Player"], v[v.abs() > lim])]
    check(P, f"{s.key}: |rORTG| within 300 (On-ball 500)", not lines, lines)

    value_ranges(s, df, WIDE, "values within what any season has reached, with room (Poss >= 600)")


# Every season: limits well past the most any season has reached (2016-17 Westbrook: 75.6% creation usage,
# 54 plays a game; 2015-16 Curry: 7.9 scoring rPC/g; 2009-10 Joel Przybilla: -127 on-ball rORTG), so they
# catch broken values, not great seasons
WIDE = {"rpc": (("Total rPC/g", -8, 15), ("Scoring rPC/g", -8, 12), ("Playmaking rPC/g", -5, 9),
                ("Total creation usage", 0, 90), ("% Playmaking", 0, 100)),
        "rortg": {"On-ball": (-150, 150)}, "rortg_default": (-150, 150), "pc": 70, "plays": 65}
# 2024-25 under --method: the tight limits it was tuned to, to catch a method change that moves values.
# rORTG on 1-2 plays a game swings widely (Elfrid Payton: -64 on 1.07 Space plays a game; Taurean Prince: -71
# on 1.0 on-ball plays; Jordan Goodwin: -72 on 1.3 transition plays)
TIGHT = {"rpc": (("Total rPC/g", -5, 12), ("Scoring rPC/g", -5, 6), ("Playmaking rPC/g", -3, 6),
                 ("Total creation usage", 0, 65), ("% Playmaking", 0, 100)),
         "rortg": {"On-ball": (-100, 70), "Transition": (-80, 70)}, "rortg_default": (-70, 70), "pc": 60, "plays": 50}


def value_ranges(s, df, lim, name, part=P):
    q = num(df, "Possessions") >= POSS_MIN
    lines = []
    for col, lo, hi in lim["rpc"]:
        v = num(df, col)
        bad = q & ((v < lo) | (v > hi))
        lines += [f"{p}: {col} {x:.2f} outside [{lo}, {hi}]" for p, x in zip(df.loc[bad, "Player"], v[bad])]
    # Category rORTG with 1+ plays a game
    for cat in CATS + ["Total", "Scoring", "Playmaking"]:
        v = num(df, f"{cat} rORTG")
        plays = num(df, f"{cat} Plays/g")
        lo, hi = lim["rortg"].get(cat, lim["rortg_default"])
        bad = q & (plays.isna() | (plays >= 1)) & ((v < lo) | (v > hi))
        lines += [f"{p}: {cat} rORTG {x:.1f} outside [{lo}, {hi}]" for p, x in zip(df.loc[bad, "Player"], v[bad])]
    for cat in CATS + ["Total", "Half court", "Off-ball", "Scoring", "Playmaking"]:
        v = num(df, f"{cat} PC/g")
        bad = q & (v.abs() > lim["pc"])
        lines += [f"{p}: {cat} PC/g {x:.1f} beyond {lim['pc']}" for p, x in zip(df.loc[bad, "Player"], v[bad])]
        v = num(df, f"{cat} Plays/g")
        bad = q & (v > lim["plays"])
        lines += [f"{p}: {cat} Plays/g {x:.1f} beyond {lim['plays']}" for p, x in zip(df.loc[bad, "Player"], v[bad])]
    check(part, f"{s.key}: {name}", not lines, lines)


# ── shot chart file ────────────────────────────────────────────────────────────────────────────────────

def shot_chart(s, df):
    if not os.path.exists(s.chart_path):
        check(P, f"{s.key}: shot chart file exists", False, s.chart_path)
        return
    ch = chart_csv(s)
    check(P, f"{s.key}: shot chart has {N_CHART_COLS} columns", len(ch.columns) == N_CHART_COLS, f"got {len(ch.columns)}")
    same = len(ch) == len(df) and (ch[CHART_KEYS].to_numpy() == df[CHART_KEYS].to_numpy()).all()
    check(P, f"{s.key}: shot chart rows match the season CSV", bool(same), f"{len(ch)} vs {len(df)} rows")
    if not same:
        return

    # FG%, 3PT FG%, FT% in [0, 100]; 3PT FG% is the 3PT zone's eFG% / 1.5; free-throw attempts not negative
    names = list(dict.fromkeys(["Total"] + list(CONTEXTS) + ["Off-ball"]
                               + [p for g in PLAYTYPE_GROUPS.values() for p in g]))
    lines = []
    for nm in names:
        for c in (f"{nm} FG%", f"{nm} 3PT FG%") + (("Total FT%",) if nm == "Total" else ()):
            v = num(ch, c)
            bad = (v < 0) | (v > 100)
            lines += [f"{p}: {c} {x:.1f}" for p, x in zip(ch.loc[bad, "Player"], v[bad])]
        v = num(ch, f"{nm} FTA")
        lines += [f"{p}: {nm} FTA {x:.1f}" for p, x in zip(ch.loc[v < -1e-9, "Player"], v[v < -1e-9])]
        e3 = num(ch, f"{nm} 3PT eFG%") if f"{nm} 3PT eFG%" in ch.columns else num(df, f"{nm} 3PT eFG%")
        g3 = num(ch, f"{nm} 3PT FG%")
        bad = ((g3 - e3 / 1.5).abs() > 1e-6) | (g3.isna() != e3.isna())
        lines += [f"{p}: {nm} 3PT FG% {a} vs 3PT eFG% / 1.5 = {b / 1.5 if pd.notna(b) else b}"
                  for p, a, b in zip(ch.loc[bad, "Player"], g3[bad], e3[bad])]
    check(P, f"{s.key}: FG%, 3PT FG% (= 3PT eFG% / 1.5) and FT% in range; FTA not negative", not lines, lines)

    # A context's attempts in each zone are its play types'; each row's zones add up to its FGA (within 5
    # shots: NBA.com's box score and its zone data differ by a shot or two for a few players)
    lines = []
    for ctx, pts in PLAYTYPE_GROUPS.items():
        for z in sz.ZONES:
            got = num(ch, f"{ctx} {z} FGA")
            exp = sum(num(ch, f"{p} {z} FGA").fillna(0.0) for p in pts)
            bad = got.notna() & ((got - exp).abs() > 0.05)
            lines += [f"{p}: {ctx} {z} FGA {a:.2f}, its play types {b:.2f}"
                      for p, a, b in zip(ch.loc[bad, "Player"], got[bad], exp[bad])]
    for name in ["Total", "Off-ball"] + list(CONTEXTS) + PLAYTYPE_GROUPS["Off-ball"] + PLAYTYPE_GROUPS["On-ball"]:
        got = num(ch, f"{name} FGA")
        exp = sum(num(ch, f"{name} {z} FGA").fillna(0.0) for z in sz.ZONES)
        bad = got.notna() & num(ch, f"{name} {sz.ZONES[0]} FGA").notna() & ((got - exp).abs() > 5.0)
        lines += [f"{p}: {name} FGA {a:.1f}, its zones {b:.1f}" for p, a, b in zip(ch.loc[bad, "Player"], got[bad], exp[bad])]
    check(P, f"{s.key}: zone attempts add up (contexts = their play types; zones = each row's FGA)", not lines, lines)

    # eFG% and catch-and-shoot % blank under 5 attempts in the zone, in range otherwise; the season CSV's
    # context zone eFG% follows the shot chart's attempts
    lines = []
    for col in ch.columns:
        if col.endswith((" eFG%", " catch-and-shoot %")) and not col.startswith("Total "):
            fga = num(ch, col.replace(" eFG%", " FGA").replace(" catch-and-shoot %", " FGA"))
            v = num(ch, col)
            hi = 150 if col.endswith("eFG%") else 100
            bad = (v.notna() & (fga < 4.99)) | (v < 0) | (v > hi + 1e-6)
            lines += [f"{p}: {col} {x:.1f} on {n:.1f} attempts" for p, x, n in zip(ch.loc[bad, "Player"], v[bad], fga[bad])]
    for ctx in CONTEXTS:
        for z in sz.ZONES:
            v = num(df, f"{ctx} {z} eFG%")
            fga = num(ch, f"{ctx} {z} FGA")
            bad = v.notna() & (fga < 4.99)
            lines += [f"{p}: season CSV {ctx} {z} eFG% shown on {n:.1f} attempts"
                      for p, n in zip(df.loc[bad, "Player"], fga[bad])]
    check(P, f"{s.key}: zone eFG% and catch-and-shoot % blank under 5 attempts, in range otherwise", not lines, lines)
