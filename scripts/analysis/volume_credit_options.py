"""
scripts/analysis/volume_credit_options.py

Step 5 follow-up in docs/2026-12-03_baseline_refinement_plan.md: compares ways of turning the
fitted player shares (one per play type) into Points Created, including the rule the user chose:

  zero PC = what the possessions would have been worth anyway. Every play earns the player's share s
  of (play-type average - half court), measured against expected volume, so a player at expected
  volume and average efficiency gets 0.

Per player-season and play type, with n plays, efficiency p, play-type average avg, half-court
points per play HC and expected plays E:

    PC = n (p - avg) + s (n - E) (avg - HC)

Below expected volume the volume part is negative. Two definitions of E are compared:

  ZL  league-average volume:          E = league plays per possession x the player's possessions
  ZP  expected for his position:      E = the step-3 expected ratio x the same, rescaled per season
                                      and play type so the totals add up to the league's plays

Either way the volume part sums to zero over the league, so the league total of each play type's
PC is the efficiency part alone. Players with no row for a play type (NBA.com omits under 10
possessions) count as n = 0, so a center with no putbacks loses s x E x (avg - HC). A missing row is
treated as unknown (no deduction) when E >= MISSING_MIN_EXPECTED and the player's unrecorded
possessions (FGA + 0.44 FTA + TOV minus play-type POSS) are at least E, since it's then probably a
gap in NBA.com's data (worst in 2023-24).
Player-seasons with no play-type rows at all are left out, as in step 4.

Also compared: A current, (i) credit only above expected for his position, (ii) credit on every
play with no zero point. s = method 2 share (5th/95th bootstrap percentiles for ranges).

Output: docs/volume_credit_options_results.md
Analysis only. Does NOT modify build_season.py.
"""

import os
import pickle
import sys
from datetime import datetime, timezone

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.analysis.baseline_bounds_test as bb
import scripts.analysis.credit_curve_fit as cf
import scripts.analysis.credit_curve_data as cd

KEYS = bb.KEYS
LABEL = {"spotup": "Spot-Up", "offscreen": "Off-Screen", "handoff": "Handoff", "prrollman": "Roll and Pop",
         "cut": "Open Rim (cut)", "offrebound": "Putbacks", "transition": "Transition"}
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "volume_credit_options_results.md")
EXAMPLES = [("Klay Thompson", "2015-16", "offscreen"), ("JJ Redick", "2015-16", "offscreen"),
            ("Andre Drummond", "2015-16", "offrebound"), ("Karl-Anthony Towns", "2015-16", "offrebound"),
            ("Brook Lopez", "2018-19", "offrebound"), ("Russell Westbrook", "2016-17", "transition"),
            ("Giannis Antetokounmpo", "2021-22", "transition"), ("Rudy Gobert", "2018-19", "cut"),
            ("Joakim Noah", "2013-14", "cut"), ("Buddy Hield", "2022-23", "spotup")]
MISSING_MIN_EXPECTED = 20   # missing row with this many expected plays or more = unknown, not zero
OUT_VARS = ["A", "B", "I", "II", "ZL", "ZP", "ZPnocov", "ZLlo", "ZLhi", "ZPlo", "ZPhi"]


def load_shares():
    s, lo, hi = {}, {}, {}
    for k in KEYS:
        with open(os.path.join(cd.CACHE_DIR, f"fit_results_{k}.pkl"), "rb") as f:
            r = pickle.load(f)
        s[k] = float(r["m2"]["flat_s"])
        boot = [b[1] for b in r["m2_boot"]]
        lo[k], hi[k] = float(np.percentile(boot, 5)), float(np.percentile(boot, 95))
    return s, lo, hi


def full_grid(prep: dict) -> pd.DataFrame:
    """long plus n = 0 rows for every play type a player-season with play-type data is missing."""
    long = prep["long"]
    have = long[["season", "PLAYER_ID"]].drop_duplicates()
    grid = have.assign(_j=1).merge(pd.DataFrame({"key": KEYS, "_j": 1}), on="_j").drop(columns="_j")
    g = grid.merge(long, on=["season", "PLAYER_ID", "key"], how="left", indicator=True)
    miss = g["_merge"] == "left_only"
    g = g.drop(columns="_merge")
    g.loc[miss, "plays"] = 0.0
    # season-level constants and player attributes for the added rows
    sk = long.groupby(["season", "key"])[["own_avg", "HC", "rate"]].first()
    for c in ["own_avg", "HC", "rate"]:
        g.loc[miss, c] = [sk.at[(s, k), c] for s, k in zip(g.loc[miss, "season"], g.loc[miss, "key"])]
    pos = prep["pos"].set_index(["season", "PLAYER_ID"])
    idx = list(zip(g.loc[miss, "season"], g.loc[miss, "PLAYER_ID"]))
    g.loc[miss, "position_index"] = pos["position_index"].reindex(idx).to_numpy()
    g.loc[miss, "poss"] = pos["poss"].reindex(idx).to_numpy()
    g.loc[miss, "exp_ratio"] = 1.0
    for k in KEYS:
        m = miss & (g["key"] == k) & g["position_index"].notna()
        g.loc[m, "exp_ratio"] = np.clip(prep["fits"][k](g.loc[m, "position_index"].to_numpy()),
                                        bb.EXP_RATIO_FLOOR, None)
    g["added"] = miss
    g["poss"] = g["poss"].fillna(0)
    return g


def coverage() -> pd.DataFrame:
    """Share of each player-season's used possessions (FGA + 0.44 FTA + TOV) that appear in the 11
    NBA.com play types, relative to that season's median among Poss >= 600 players, capped at 1.
    Partial play-type data (mostly mid-season trades) would otherwise read as low volume."""
    rows = []
    for s in cd.SEASONS:
        df = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging", f"{s}__regular.parquet"))
        pc = [c for c in df.columns if c.startswith("nba_pt_") and c.endswith("__POSS")]
        used = df["nba_trad__FGA"] + 0.44 * df["nba_trad__FTA"] + df["nba_trad__TOV"]
        rows.append(pd.DataFrame({"season": s, "PLAYER_ID": df["PLAYER_ID"].astype("int64"),
                                  "cov_raw": df[pc].sum(axis=1, min_count=1) / used.where(used > 0),
                                  "unrecorded": used - df[pc].sum(axis=1)}))
    return pd.concat(rows, ignore_index=True)


def build_grid(prep: dict):
    """Full player-season x play-type grid with data coverage and expected plays (league-average and for
    his position). Returns (g, scale_by): scale_by = rescaling factor for the position version per (season, key)."""
    g = full_grid(prep)
    print(f"[INFO] {int(g['added'].sum())} zero-play rows added to {int((~g['added']).sum())} existing")

    # Expected plays count only the possessions the play-type data records
    cov = coverage()
    g = g.merge(cov, on=["season", "PLAYER_ID"], how="left")
    med = g[g["poss"] >= bb.POSS_MIN].drop_duplicates(["season", "PLAYER_ID"]).groupby("season")["cov_raw"].median()
    g["cov"] = (g["cov_raw"] / g["season"].map(med)).clip(upper=1.0).fillna(1.0)

    def expected_plays(c):
        """Expected plays on covered possessions: league-average (empirical rate, so it sums to the
        league's plays) and for his position (rescaled to do the same). anc_L / anc_P in the frame."""
        cposs = g["poss"] * c
        tot = pd.DataFrame({"n": g["plays"], "p": cposs, "s": g["season"], "k": g["key"]}).groupby(["s", "k"]).sum()
        rate = pd.Series(list(zip(g["season"], g["key"]))).map((tot["n"] / tot["p"]).to_dict()).to_numpy()
        aL = rate * cposs
        raw = g["exp_ratio"] * aL
        sc = g.groupby(["season", "key"])["plays"].transform("sum") / raw.groupby([g["season"], g["key"]]).transform("sum")
        return aL, raw * sc, sc.groupby([g["season"], g["key"]]).first()

    g["anc_L"], g["anc_P"], scale_by = expected_plays(g["cov"])
    # A missing row is real low volume when he ran few (NBA.com drops rows under 10 possessions) but
    # probably a gap in NBA.com's data when many were expected and his unrecorded possessions (used
    # minus recorded in play types) could hold them: treat those as unknown, with no expected plays
    # and so no deduction, and recompute so the league totals still match.
    g["unknown"] = (g["added"] & (g["anc_P"] >= MISSING_MIN_EXPECTED)
                    & (g["unrecorded"].fillna(0.0) >= g["anc_P"]))
    known = (~g["unknown"]).astype(float)
    g["anc_L"], g["anc_P"], scale_by = expected_plays(g["cov"] * known)
    _, g["anc_P_nocov"], _ = expected_plays(known)
    print(f"[INFO] {int(g['unknown'].sum())} missing rows with {MISSING_MIN_EXPECTED}+ expected plays and room in his data treated as unknown")

    return g, scale_by


def main() -> int:
    s, s_lo, s_hi = load_shares()
    print("[INFO] Method 2 flat shares: " + ", ".join(f"{k} {v:.2f}" for k, v in s.items()))
    print("[INFO] Re-running pipeline phases...")
    prep = bb.prepare(verbose=False)
    g, scale_by = build_grid(prep)

    n, avg, hc = g["plays"], g["own_avg"], g["HC"]
    eff_shift = ((g["b_current"] - avg) * n).fillna(0.0)        # current -> own-average baseline
    sk = g["key"].map(s); sk_lo = g["key"].map(s_lo); sk_hi = g["key"].map(s_hi)
    gap = avg - hc
    g["d_A"] = 0.0
    g["d_B"] = eff_shift
    g["d_ZL"] = eff_shift + sk * (n - g["anc_L"]) * gap
    g["d_ZP"] = eff_shift + sk * (n - g["anc_P"]) * gap
    g["d_ZPnocov"] = eff_shift + sk * (n - g["anc_P_nocov"]) * gap
    g["d_ZLlo"] = eff_shift + sk_lo * (n - g["anc_L"]) * gap
    g["d_ZLhi"] = eff_shift + sk_hi * (n - g["anc_L"]) * gap
    g["d_ZPlo"] = eff_shift + sk_lo * (n - g["anc_P"]) * gap
    g["d_ZPhi"] = eff_shift + sk_hi * (n - g["anc_P"]) * gap
    flat = {k: cf.FLAT(v) for k, v in s.items()}
    yv = (n / (g["rate"] * g["poss"] / 100).clip(lower=1e-9)).to_numpy()
    for v, rule in (("I", "from_expected"), ("II", "from_zero")):
        A = np.zeros(len(g))
        for k in KEYS:
            m = (g["key"] == k).to_numpy()
            A[m] = cf.credit_share(yv[m], g.loc[m, "exp_ratio"].to_numpy(), flat[k], rule)
        b = (1 - A) * avg + A * hc
        g[f"d_{v}"] = ((g["b_current"] - b) * n).fillna(0.0)

    prep2 = dict(prep); prep2["long"] = g.drop(columns=[c for c in g.columns if c.startswith("b_") and c != "b_current"])
    P, Q, rate_g, rate_75 = bb.assemble(prep2, OUT_VARS)
    team_poss = P.groupby("season")["poss"].sum() / 5
    keep = [c for c in g.columns if c.startswith("d_") or c in
            ("season", "PLAYER_ID", "key", "plays", "poss", "position_index", "anc_L", "anc_P", "anc_P_nocov", "cov", "added", "own_avg", "HC")]
    g[keep].to_parquet(os.path.join(cd.CACHE_DIR, "volume_credit_long.parquet"))
    P.to_parquet(os.path.join(cd.CACHE_DIR, "volume_credit_players.parquet"))

    L = []; a = L.append
    NM = {"A": "Current", "B": "No volume credit", "I": "(i) Credit above expected only",
          "II": "(ii) Credit every play, no zero point", "ZL": "New, vs league-average volume",
          "ZP": "New, vs expected for position", "ZPnocov": "New, vs expected for position, no data-gap adjustment"}
    a("# Volume credit options — results")
    a("")
    a(f"**Generated:** {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}  ")
    a("**Script:** `scripts/analysis/volume_credit_options.py`  ")
    a("**Plan step:** 5 follow-up, `docs/2026-12-03_baseline_refinement_plan.md`; shares from `docs/credit_curve_results.md`")
    a("")
    a("**Rule:** zero PC is what the possessions would have been worth anyway. Every play earns the player's "
      "share s of (play-type average − half court), measured against expected volume, so a player at expected "
      "volume and average efficiency gets 0:")
    a("")
    a("    PC = n·(p − avg) + s·(n − E)·(avg − HC)")
    a("")
    a("E is the expected number of plays. Two versions are compared:")
    a("")
    a("- **New, vs league-average volume:** E = league plays per possession × the player's possessions.")
    a("- **New, vs expected for position:** E = expected volume for his position from step 3, rescaled per season and "
      f"play type so the totals add up to the league's plays (scale factors {scale_by.min():.2f}–{scale_by.max():.2f}).")
    nunk = int(g.loc[g["poss"] >= bb.POSS_MIN, "unknown"].sum())
    a("- Below E the volume part is negative. A player with no row for a play type usually counts as n = 0 "
      "(NBA.com drops rows under 10 possessions). The missing row is treated as unknown instead, with no "
      f"deduction, when E is {MISSING_MIN_EXPECTED} or more and his unrecorded possessions (used possessions "
      "minus those in his play-type rows) are at least E: then the plays probably happened and NBA.com lost "
      f"the row ({nunk} qualified player-season play types).")
    qc = g[g["poss"] >= bb.POSS_MIN].drop_duplicates(["season", "PLAYER_ID"])["cov"]
    a("- **Adjustment for gaps in the play-type data:** E is scaled down by the share of the player's used "
      "possessions (FGA + 0.44 FTA + TOV) that appear in the 11 play types, relative to the season's median, "
      f"capped at 1. {100 * (qc < 0.8).mean():.0f}% of qualified player-seasons are below 0.8, mostly mid-season "
      "trades with partial rows. Without it those players lose credit for plays the data never recorded (shown "
      "as \"no data-gap adjustment\" below).")
    a("- Also compared: (i) credit only above expected for his position, and (ii) credit on every play with no "
      "zero point.")
    a("")
    a("**Shares used (method 2):** " + ", ".join(f"{LABEL[k]} {s[k]:.2f}" for k in KEYS))
    a("")

    a("## 1. Change in the league total vs current, per 100 team possessions")
    a("")
    a("\"No volume credit\" (every play judged against its own average) is shown because both new versions "
      "equal it at league level: their volume part sums to zero.")
    a("")
    a("| Play type | " + " | ".join(NM[v] for v in ("B", "I", "II", "ZL", "ZP")) + " |")
    a("|---|---|---|---|---|---|")
    def shift(v, k): return (100 * P[f"d_{v}_{k}"].groupby(P["season"]).sum() / team_poss).mean()
    for k in KEYS:
        a(f"| {LABEL[k]} | " + " | ".join(f"{shift(v, k):+.2f}" for v in ("B", "I", "II", "ZL", "ZP")) + " |")
    allr = {v: (100 * P[f"d_{v}_all"].groupby(P["season"]).sum() / team_poss).mean() for v in ("B", "I", "II", "ZL", "ZP")}
    a("| **All seven** | " + " | ".join(f"{allr[v]:+.2f}" for v in ("B", "I", "II", "ZL", "ZP")) + " |")
    a("")

    a("## 2. Size of the change per qualified player, Total rPC/75")
    a("")
    a("| Comparison | Mean |Δ| | 90th pct |Δ| | Max |Δ| |")
    a("|---|---|---|---|")
    for v1, v2 in (("A", "I"), ("A", "II"), ("A", "ZL"), ("A", "ZP"), ("I", "ZP"), ("ZP", "ZL"), ("A", "ZPnocov")):
        d = (Q[f"pc75_{v2}"] - Q[f"pc75_{v1}"]).abs()
        a(f"| {NM[v1]} → {NM[v2]} | {d.mean():.2f} | {d.quantile(.9):.2f} | {d.max():.2f} |")
    a("")

    # 3. Examples
    a("## 3. Examples, this play type only (rPC/g change vs current)")
    a("")
    a("| Player | Season | Play type | Plays | E, league average | E, for position | " +
      " | ".join(NM[v] for v in ("I", "II", "ZL", "ZP")) + " |")
    a("|---|---|---|---|---|---|---|---|---|---|")
    for name, season, k in EXAMPLES:
        r = P[(P["Player"] == name) & (P["season"] == season)]
        gr = g[(g["PLAYER_ID"].isin(r["PLAYER_ID"])) & (g["season"] == season) & (g["key"] == k)]
        if r.empty or gr.empty:
            a(f"| {name} | {season} | {LABEL[k]} | — | — | — | — | — | — | — |"); continue
        i = r.index[0]; gr = gr.iloc[0]
        cells = [f"{float(rate_g(P[f'd_{v}_{k}'])[i]):+.2f}" for v in ("I", "II", "ZL", "ZP")]
        a(f"| {name} | {season} | {LABEL[k]} | {gr['plays']:.0f} | {gr['anc_L']:.0f} | {gr['anc_P']:.0f} | " + " | ".join(cells) + " |")
    a("")

    # 4. Outliers
    a("## 4. Outliers: biggest changes vs current, qualified players, Total rPC/g")
    a("")
    a("Ranked by the larger change of the two new versions in this play type. Range = the new version with the "
      "5th and 95th percentile share.")
    a("")
    for k in KEYS:
        dL = rate_g(Q[f"d_ZL_{k}"]); dP = rate_g(Q[f"d_ZP_{k}"])
        top = np.maximum(dL.abs(), dP.abs()).sort_values(ascending=False).head(10).index
        a(f"**{LABEL[k]}**")
        a("")
        a(f"| Player | Season | Pos. | Now | {NM['I']} | {NM['ZL']} | Range | {NM['ZP']} | Range |")
        a("|---|---|---|---|---|---|---|---|---|")
        for i in top:
            rr = Q.loc[i]
            def after(v): return rr["pcg_A"] + float(rate_g(Q[f"d_{v}_{k}"])[i])
            rl = sorted([after("ZLlo"), after("ZLhi")]); rp = sorted([after("ZPlo"), after("ZPhi")])
            pi = "—" if pd.isna(rr["position_index"]) else f"{rr['position_index']:.2f}"
            a(f"| {rr['Player']} | {rr['season']} | {pi} | {rr['pcg_A']:.2f} | {after('I'):.2f} | {after('ZL'):.2f} | "
              f"{rl[0]:.2f}–{rl[1]:.2f} | {after('ZP'):.2f} | {rp[0]:.2f}–{rp[1]:.2f} |")
        a("")

    # 5. Overall movers in Total PC
    a("## 5. Biggest overall changes, all seven play types, qualified players (Total rPC/75)")
    a("")
    for v in ("ZP", "ZL"):
        d = Q[f"pc75_{v}"] - Q["pc75_A"]
        a(f"**{NM[v]}**")
        a("")
        a("| Player | Season | Pos. | Now | After | Change |")
        a("|---|---|---|---|---|---|")
        for i in list(d.sort_values().head(6).index) + list(d.sort_values().tail(6).index[::-1]):
            rr = Q.loc[i]
            pi = "—" if pd.isna(rr["position_index"]) else f"{rr['position_index']:.2f}"
            a(f"| {rr['Player']} | {rr['season']} | {pi} | {rr['pc75_A']:.2f} | {rr[f'pc75_{v}']:.2f} | {d[i]:+.2f} |")
        a("")

    # 6. Position bands
    a("## 6. Average change by position, qualified players (Total rPC/75)")
    a("")
    a("| Band | Players | " + " | ".join(NM[v] for v in ("I", "II", "ZL", "ZP")) + " |")
    a("|---|---|---|---|---|---|")
    for lo, hi, nm in bb.BANDS:
        m = (Q["position_index"] >= lo) & (Q["position_index"] < hi)
        a(f"| {nm} | {int(m.sum())} | " + " | ".join(f"{(Q.loc[m, f'pc75_{v}'] - Q.loc[m, 'pc75_A']).mean():+.2f}"
                                                   for v in ("I", "II", "ZL", "ZP")) + " |")
    a("")

    # 7. Stability
    a("## 7. Year-over-year stability (Total rPC/75, Poss ≥ 600 both seasons)")
    a("")
    nxt = {x: cd.SEASONS[i + 1] for i, x in enumerate(cd.SEASONS[:-1])}
    Qn = Q.assign(ns=Q["season"].map(nxt)).dropna(subset=["ns"])
    pr = Qn.merge(Q, left_on=["ns", "PLAYER_ID"], right_on=["season", "PLAYER_ID"], suffixes=("", "_n"))
    pr["moved"] = pr["Tm"] != pr["Tm_n"]
    a("| Version | Movers r | Stayers r |")
    a("|---|---|---|")
    for v in ("A", "B", "I", "II", "ZL", "ZP", "ZPnocov"):
        mv, st = pr[pr["moved"]], pr[~pr["moved"]]
        a(f"| {NM[v]} | {mv[f'pc75_{v}'].corr(mv[f'pc75_{v}_n']):.4f} | {st[f'pc75_{v}'].corr(st[f'pc75_{v}_n']):.4f} |")
    a("")

    tmp = RESULTS_DOC + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(chr(10).join(L) + chr(10))
    os.replace(tmp, RESULTS_DOC)
    print(f"[OK]   Written: {RESULTS_DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
