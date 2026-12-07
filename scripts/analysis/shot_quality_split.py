"""
scripts/analysis/shot_quality_split.py

Step 12 of docs/2026-12-03_baseline_refinement_plan.md: split the quality of shots set up by a pass
between the passer and the shooter.

Three tests on one season with per-shot xFG (2025-26):

  1. Does the quality of the shots a shooter gets from passes differ between shooters by more than
     noise? Compare alternate games, and the first and second halves of the season.
  2. How much of it is the shooter's own? Split each shot's quality into a passer part and a shooter
     part, using every assisted make (which names both players).
  3. How well does sorting shots by distance, three-point flag and description match each player's
     NBA.com tracking totals (catch-and-shoot, pull-ups, inside 10 feet)?

Misses. We see the passer on made shots only. Each assisted make with xFG q stands in for 1/q attempts
of that quality (as for the passer's shot-quality estimate, scripts/calculate/shot_quality.py), so
weighting makes by 1/q gives averages over attempts, misses included. Same rules as the passer side:
shots after a dribble move left out, xFG floored at XFG_FLOOR.

Kinds of shot that can follow a pass: catch-and-shoot threes, catch-and-shoot twos (jump shots from
10 feet out), and shots inside 10 feet. Putbacks and tips are left out. Each shot's quality is its
expected points (2 or 3 x xFG) minus the league's average for its kind, over attempts.

Output: docs/shot_quality_split_results.md
Analysis only. Does NOT modify the pipeline.
"""

import argparse
import os
import sys
import time
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix, hstack
from scipy.sparse.linalg import lsqr

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, REPO_ROOT)
from scripts.calculate.config import XFG_FLOOR, XFG_DRIBBLE_WORDS, XFG_PADDING_VOLUME  # noqa: E402

OUT_DOC = os.path.join(REPO_ROOT, "docs", "shot_quality_split_results.md")
PASS_KINDS = ["Catch-and-shoot three", "Catch-and-shoot two", "Inside 10 feet"]
PUTBACK_WORDS = ("tip", "putback")
TRACK_RANGES = {"Catch and Shoot": "Catch and shoot", "Pullups": "Pull-up", "Less Than 10 ft": "Inside 10 feet"}


# ---------------------------------------------------------------- data

def load_shots(season: str) -> pd.DataFrame:
    p = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", "nba_shot_quality.parquet")
    d = pd.read_parquet(p)
    desc = d["descriptor"].fillna("").str.lower()
    move = desc.apply(lambda s: any(w in s for w in XFG_DRIBBLE_WORDS))
    putback = desc.apply(lambda s: any(w in s for w in PUTBACK_WORDS))
    jump = d["sub_type"].eq("Jump Shot")
    near = d["shot_distance"] < 10
    d["kind"] = np.select(
        [move, putback, d["three"], jump & ~near, near],
        ["After a move", "Putback", PASS_KINDS[0], PASS_KINDS[1], PASS_KINDS[2]], "Other")
    # Tracking-style sorting for test 3 (all shots, makes and misses)
    d["track"] = np.select([near, jump & move, jump], ["Inside 10 feet", "Pull-up", "Catch and shoot"], "Other")
    d["v"] = np.where(d["three"], 3.0, 2.0)
    d["q"] = np.maximum(d["xfg"], XFG_FLOOR)
    d["gid"] = d["game_id"].astype("int64")
    return d


def fetch_tracking(season: str, refresh: bool) -> pd.DataFrame:
    """Per-player tracking shot totals (FGA, FGM) for catch-and-shoot, pull-ups and inside 10 feet."""
    cache = os.path.join(REPO_ROOT, "assets", "data", "raw", season, "regular", "nba_tracking_shots_players.parquet")
    if os.path.exists(cache) and not refresh:
        return pd.read_parquet(cache)
    from nba_api.stats.endpoints import leaguedashplayerptshot
    parts = []
    for rng, label in TRACK_RANGES.items():
        for attempt in range(5):
            try:
                df = leaguedashplayerptshot.LeagueDashPlayerPtShot(
                    season=season, season_type_all_star="Regular Season", per_mode_simple="Totals",
                    general_range_nullable=rng, timeout=60).get_data_frames()[0]
                break
            except Exception as e:  # noqa: BLE001
                print(f"[WARN] {rng}: {e}; retry {attempt + 1}")
                time.sleep(3 * (attempt + 1))
        else:
            raise RuntimeError(f"Tracking fetch failed for {rng}")
        df = df[["PLAYER_ID", "FGA", "FGM"]].copy()
        df["track"] = label
        parts.append(df)
        time.sleep(1)
    out = pd.concat(parts, ignore_index=True)
    tmp = cache + ".tmp"
    out.to_parquet(tmp, index=False)
    os.replace(tmp, cache)
    print(f"[OK] Cached {cache}")
    return out


def assisted_pass_makes(d: pd.DataFrame, fine: bool = False) -> pd.DataFrame:
    """fine=True splits inside 10 feet into dunks, other shots under 4 feet and 4-10 feet, and
    catch-and-shoot twos into 10-16 and 16+ feet."""
    a = d[(d["made"] == 1) & d["assist_id"].notna() & d["kind"].isin(PASS_KINDS)].copy()
    if fine:
        ins, c2 = a["kind"].eq(PASS_KINDS[2]), a["kind"].eq(PASS_KINDS[1])
        dunk = a["sub_type"].eq("DUNK")
        a.loc[ins & dunk, "kind"] = "Dunk"
        a.loc[ins & ~dunk & (a["shot_distance"] < 4), "kind"] = "Under 4 feet"
        a.loc[ins & ~dunk & (a["shot_distance"] >= 4), "kind"] = "4-10 feet"
        a.loc[c2 & (a["shot_distance"] < 16), "kind"] = "Catch-and-shoot two, 10-16 feet"
        a.loc[c2 & (a["shot_distance"] >= 16), "kind"] = "Catch-and-shoot two, 16+ feet"
    a["passer"] = a["assist_id"].astype("int64")
    a["shooter"] = a["shooter_id"].astype("int64")
    a["w"] = 1.0 / a["q"]
    lg = a.groupby("kind").apply(lambda g: g["v"].sum() / g["w"].sum(), include_groups=False)
    a["L"] = a["kind"].map(lg)
    a["y"] = a["v"] * a["q"] - a["L"]          # expected points of the shot minus its kind's league average
    return a


# ---------------------------------------------------------------- test 1

def shooter_gap(a: pd.DataFrame) -> pd.DataFrame:
    """Per shooter: estimated attempts after passes and quality above the league per attempt."""
    g = a.assign(r=a["v"] - a["w"] * a["L"]).groupby("shooter").agg(
        makes=("v", "size"), att=("w", "sum"), gap=("r", "sum"))
    g["per_att"] = g["gap"] / g["att"]
    return g


def wcorr(x, y, w) -> float:
    mx, my = np.average(x, weights=w), np.average(y, weights=w)
    c = np.average((x - mx) * (y - my), weights=w)
    return c / np.sqrt(np.average((x - mx) ** 2, weights=w) * np.average((y - my) ** 2, weights=w))


def split_half(a: pd.DataFrame, mask: pd.Series, min_makes: int) -> dict:
    h1, h2 = shooter_gap(a[mask]), shooter_gap(a[~mask])
    m = h1.join(h2, lsuffix="_1", rsuffix="_2", how="inner")
    m = m[(m["makes_1"] >= min_makes) & (m["makes_2"] >= min_makes)]
    w = 1 / (1 / m["att_1"] + 1 / m["att_2"])
    x, y = m["per_att_1"], m["per_att_2"]
    mx, my = np.average(x, weights=w), np.average(y, weights=w)
    cov = np.average((x - mx) * (y - my), weights=w)
    var = 0.5 * (np.average((x - mx) ** 2, weights=w) + np.average((y - my) ** 2, weights=w))
    return {"players": len(m), "r": wcorr(x, y, w), "sd_obs": np.sqrt(var), "sd_true": np.sqrt(max(cov, 0))}


# ---------------------------------------------------------------- test 2

def two_way(a: pd.DataFrame, lam: float) -> tuple[pd.Series, pd.Series]:
    """Weighted ridge: y = passer part + shooter part. lam is in estimated attempts."""
    P = pd.Categorical(a["passer"])
    S = pd.Categorical(a["shooter"])
    n = len(a)
    sw = np.sqrt(a["w"].to_numpy())
    rows = np.arange(n)
    XP = csr_matrix((sw, (rows, P.codes)), shape=(n, len(P.categories)))
    XS = csr_matrix((sw, (rows, S.codes)), shape=(n, len(S.categories)))
    X = hstack([XP, XS]).tocsr()
    coef = lsqr(X, a["y"].to_numpy() * sw, damp=np.sqrt(lam), atol=1e-10, btol=1e-10, iter_lim=20000)[0]
    k = len(P.categories)
    return pd.Series(coef[:k], index=P.categories), pd.Series(coef[k:], index=S.categories)


def variance_split(a: pd.DataFrame, mask: pd.Series, lam: float) -> dict:
    """Signal variance of the passer and shooter parts across shots, from fits on two halves."""
    p1, s1 = two_way(a[mask], lam)
    p2, s2 = two_way(a[~mask], lam)
    out = {}
    for name, e1, e2, col in [("passer", p1, p2, "passer"), ("shooter", s1, s2, "shooter")]:
        x, y = a[col].map(e1), a[col].map(e2)
        ok = x.notna() & y.notna()
        w = a.loc[ok, "w"]
        x, y = x[ok], y[ok]
        mx, my = np.average(x, weights=w), np.average(y, weights=w)
        out[name] = max(np.average((x - mx) * (y - my), weights=w), 0.0)
    tot = out["passer"] + out["shooter"]
    out["shooter_share"] = out["shooter"] / tot if tot > 0 else np.nan
    return out


# ---------------------------------------------------------------- report

def main() -> int:
    ap = argparse.ArgumentParser(description="Step 12: split shot quality between passer and shooter.")
    ap.add_argument("--season", default="2025-26")
    ap.add_argument("--min-makes", type=int, default=40, help="Assisted makes per half for test 1")
    ap.add_argument("--prior-makes", type=float, default=50, help="Ridge strength for the full-season split")
    ap.add_argument("--min-poss", type=int, default=600)
    ap.add_argument("--refresh-tracking", action="store_true")
    ap.add_argument("--out", default=OUT_DOC)
    args = ap.parse_args()

    d = load_shots(args.season)
    a = assisted_pass_makes(d)
    print(f"[INFO] {len(d):,} shots, {len(a):,} assisted makes after a pass")
    mean_w = a["w"].mean()

    stg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{args.season}__regular.parquet"),
                          columns=["PLAYER_ID", "Player", "nba_trad__TEAM_ABBREVIATION", "pbp__OffPoss",
                                   "nba_pass__POTENTIAL_AST"])
    stg = stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    stg["PLAYER_ID"] = stg["PLAYER_ID"].astype("int64")
    stg = stg.set_index("PLAYER_ID")
    name = stg["Player"]

    # ---- test 1
    alt = (a["gid"] % 2) == 0
    dates = sorted(a["game_date"].unique())
    first = a["game_date"] <= dates[len(dates) // 2]
    t1 = {"Alternate games": split_half(a, alt, args.min_makes),
          "First and second half": split_half(a, first, args.min_makes)}
    for k, v in t1.items():
        print(f"[INFO] Test 1, {k}: {v['players']} shooters, r = {v['r']:.2f}")

    # ---- test 2
    lam_small = 5 * mean_w
    t2 = {k: variance_split(a, m, lam_small) for k, m in
          [("Alternate games", alt), ("First and second half", first)]}
    for k, v in t2.items():
        print(f"[INFO] Test 2, {k}: shooter share {v['shooter_share']:.2f}")
    af = assisted_pass_makes(d, fine=True)
    altf = (af["gid"] % 2) == 0
    firstf = af["game_date"] <= dates[len(dates) // 2]
    rob = {"t1": split_half(af, altf, args.min_makes),
           "t2": {k: variance_split(af, m, lam_small) for k, m in
                  [("Alternate games", altf), ("First and second half", firstf)]}}
    print(f"[INFO] Finer kinds: test 1 r = {rob['t1']['r']:.2f}; shooter share "
          f"{rob['t2']['Alternate games']['shooter_share']:.2f}")
    pe, se = two_way(a, args.prior_makes * mean_w)
    a["p_part"] = a["passer"].map(pe)
    a["s_part"] = a["shooter"].map(se)

    sh = shooter_gap(a).join(a.assign(pw=a["w"] * a["p_part"], swt=a["w"] * a["s_part"])
                             .groupby("shooter")[["pw", "swt"]].sum())
    sh["poss"] = stg["pbp__OffPoss"].reindex(sh.index)
    sh["change75"] = -75 * sh["pw"] / sh["poss"]          # shooter's baseline rises by the passers' parts
    sh["own"] = se.reindex(sh.index)
    sh["from_passers"] = sh["pw"] / sh["att"]

    ps = a.assign(sw2=a["w"] * a["s_part"]).groupby("passer").agg(makes=("v", "size"), att=("w", "sum"),
                                                                  sw2=("sw2", "sum"))
    ps["shooters_part"] = ps["sw2"] / ps["att"]            # per estimated attempt
    ps["own"] = pe.reindex(ps.index)
    ps["poss"] = stg["pbp__OffPoss"].reindex(ps.index)
    pa = stg["nba_pass__POTENTIAL_AST"].reindex(ps.index).fillna(0)
    # Approximate: padding gives the estimate a weight of 600 / (plays + 600) in padded PPPA
    ps["change75"] = -75 * pa * XFG_PADDING_VOLUME / (pa + XFG_PADDING_VOLUME) * ps["shooters_part"] / ps["poss"]

    qs = sh[sh["poss"] >= args.min_poss].copy()
    qp = ps[ps["poss"] >= args.min_poss].copy()

    # ---- test 3
    tr = fetch_tracking(args.season, args.refresh_tracking)
    ours = d[d["track"] != "Other"].groupby(["shooter_id", "track"]).agg(FGA=("made", "size"), FGM=("made", "sum"))
    ours = ours.reset_index().rename(columns={"shooter_id": "PLAYER_ID"})
    cmp_ = ours.merge(tr, on=["PLAYER_ID", "track"], how="outer", suffixes=("_ours", "_nba")).fillna(0)
    t3 = []
    for k in TRACK_RANGES.values():
        c = cmp_[cmp_["track"] == k]
        big = c[c["FGA_nba"] >= 100]
        t3.append({"kind": k, "ours": c["FGA_ours"].sum(), "nba": c["FGA_nba"].sum(),
                   "r": np.corrcoef(big["FGA_ours"], big["FGA_nba"])[0, 1], "players": len(big),
                   "mad": (big["FGA_ours"] / big["FGA_nba"] - 1).abs().median()})
        print(f"[INFO] Test 3, {k}: ours {t3[-1]['ours']:,.0f} vs NBA {t3[-1]['nba']:,.0f}, r = {t3[-1]['r']:.2f}")

    # ---- write
    L = []
    w = L.append
    w("# Shot quality between passer and shooter")
    w("")
    w(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    w("**Script:** `scripts/analysis/shot_quality_split.py`  ")
    w("**Plan:** `docs/2026-12-03_baseline_refinement_plan.md`, step 12")
    w("")
    w(f"Season {args.season}. {len(d):,} shots; {len(a):,} assisted makes of a kind that can follow a pass "
      "(catch-and-shoot threes and twos, shots inside 10 feet; shots after a dribble move and putbacks left "
      f"out). Each make stands for 1/xFG attempts (xFG floored at {XFG_FLOOR}), so averages are over attempts, "
      "misses included. A shot's quality is its expected points minus the league average for its kind.")
    w("")
    w("League average expected points per attempt, by kind: " + ", ".join(
        f"{k} {a.loc[a['kind'] == k, 'L'].iloc[0]:.3f}" for k in PASS_KINDS) + ".")
    w("")

    w("## Test 1: do shooters get different quality from passes, beyond noise?")
    w("")
    w(f"Quality above the league per estimated attempt, for each shooter, in two halves of the season. "
      f"Shooters with at least {args.min_makes} assisted makes in each half. Correlation weighted by attempts. "
      "The spread beyond noise is the square root of the covariance between halves.")
    w("")
    w("| Split | Shooters | Correlation between halves | Spread, observed (points per attempt) | Spread beyond noise |")
    w("|---|---|---|---|---|")
    for k, v in t1.items():
        w(f"| {k} | {v['players']} | {v['r']:.2f} | {v['sd_obs']:.3f} | {v['sd_true']:.3f} |")
    w("")

    w("## Test 2: how much belongs to the shooter")
    w("")
    w("Each assisted make's quality is split into a passer part and a shooter part (weighted ridge on all "
      "assisted makes, each player once as passer and once as shooter). The variance beyond noise of each part "
      "across shots comes from fits on two halves (covariance of the halves' parts).")
    w("")
    w("| Split | Passer part, variance | Shooter part, variance | Shooter's share |")
    w("|---|---|---|---|")
    for k, v in t2.items():
        w(f"| {k} | {v['passer']:.4f} | {v['shooter']:.4f} | {v['shooter_share']:.2f} |")
    w("")
    w("**Finer kinds of shot** (inside 10 feet split into dunks, other shots under 4 feet and 4-10 feet; "
      "catch-and-shoot twos split at 16 feet), so that a shooter's mix within a kind isn't counted as quality: "
      f"test 1 correlation between alternate games {rob['t1']['r']:.2f}, spread beyond noise "
      f"{rob['t1']['sd_true']:.3f}. Shooter's share " + ", ".join(
          f"{k.lower()} {v['shooter_share']:.2f}" for k, v in rob["t2"].items()) +
      " (passer part, variance " + ", ".join(f"{v['passer']:.5f}" for v in rob["t2"].values()) + ").")
    w("")
    w(f"Full-season split with the equivalent of {args.prior_makes:.0f} makes at the league average for each "
      f"player. Players with at least {args.min_poss} possessions.")
    w("")
    w("**Size.** Change in PC per 75 if the shooter gives up his passers' parts and each passer gives up his "
      "shooters' parts. The passer change is approximate: the estimate enters padded PPPA with a weight of "
      f"{XFG_PADDING_VOLUME} / (plays + {XFG_PADDING_VOLUME}).")
    w("")
    w("| | Players | SD per 75 | 5th percentile | 95th percentile | Largest |")
    w("|---|---|---|---|---|---|")
    for lab, s in [("Shooters", qs["change75"].dropna()), ("Passers", qp["change75"].dropna())]:
        w(f"| {lab} | {len(s)} | {s.std():.3f} | {s.quantile(.05):+.3f} | {s.quantile(.95):+.3f} | "
          f"{s.abs().max():.3f} |")
    w("")

    def tbl(df, cols, heads, fmts):
        w("| Player | Tm | " + " | ".join(heads) + " |")
        w("|---|---|" + "---|" * len(heads))
        for pid, x in df.iterrows():
            w(f"| {name.get(pid, pid)} | {stg['nba_trad__TEAM_ABBREVIATION'].get(pid, '')} | " +
              " | ".join(f.format(x[c]) for c, f in zip(cols, fmts)) + " |")
        w("")

    sc = ["makes", "att", "per_att", "own", "from_passers", "change75"]
    sh_h = ["Assisted makes", "Est. attempts", "Quality per attempt", "His own part", "Passers' part",
            "Change, rPC/75"]
    sf = ["{:.0f}", "{:.0f}", "{:+.3f}", "{:+.3f}", "{:+.3f}", "{:+.2f}"]
    big_s = qs[qs["makes"] >= 100]
    w("**Shooters with the best shots from passes** (100+ assisted makes)")
    w("")
    tbl(big_s.nlargest(12, "per_att"), sc, sh_h, sf)
    w("**Shooters with the worst shots from passes**")
    w("")
    tbl(big_s.nsmallest(12, "per_att"), sc, sh_h, sf)
    w("**Largest shooter changes**")
    w("")
    tbl(pd.concat([qs.nsmallest(8, "change75"), qs.nlargest(8, "change75")]), sc, sh_h, sf)

    pc = ["makes", "att", "own", "shooters_part", "change75"]
    ph = ["Assisted makes", "Est. attempts", "His own part", "Shooters' part", "Change, rPC/75 (approx.)"]
    pf = ["{:.0f}", "{:.0f}", "{:+.3f}", "{:+.3f}", "{:+.2f}"]
    big_p = qp[qp["makes"] >= 100]
    w("**Passers: largest own parts** (100+ assisted makes)")
    w("")
    tbl(big_p.nlargest(12, "own"), pc, ph, pf)
    w("**Largest passer changes**")
    w("")
    tbl(pd.concat([qp.nsmallest(8, "change75"), qp.nlargest(8, "change75")]), pc, ph, pf)

    w("## Test 3: sorting shots against NBA.com tracking totals")
    w("")
    w("Every shot, makes and misses: inside 10 feet by distance; farther jump shots are pull-ups if the "
      "description shows a dribble move, otherwise catch-and-shoot. Compared with NBA.com's tracking totals "
      "for each player. Correlation and median gap for players with 100+ tracking attempts of that kind.")
    w("")
    w("| Kind | Our attempts | NBA.com attempts | Players | Correlation | Median gap per player |")
    w("|---|---|---|---|---|---|")
    for x in t3:
        w(f"| {x['kind']} | {x['ours']:,.0f} | {x['nba']:,.0f} | {x['players']} | {x['r']:.2f} | {x['mad']:.0%} |")
    w("")

    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    os.replace(tmp, args.out)
    print(f"[OK] Wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
