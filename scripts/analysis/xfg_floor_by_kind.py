"""
scripts/analysis/xfg_floor_by_kind.py

Tests the xFG floor in the shot-quality estimate (shot_quality.py): one floor for every shot against a
floor for each kind of shot (threes, and twos under 3, 3-10, 10-16 and 16+ feet), set at a percentile
of that kind's xFG or a fraction of its average.

Three measures, lower is better: the odd/even-game test that picks the estimate's settings in
xfg_prior_test.py (RMSE at the best padding), 2025-26 predicting 2026-27 to date, and how closely the
sum of 1/xFG over each passer's assisted makes tracks his real potential assists (100+ assists).
Also prints the change in Total rPC/75 against a single 0.40 floor.

Result (2025-26): no version is clearly more accurate (odd/even 0.1551-0.1586, next season
0.1448-0.1462, potential assists within 5.6-6.7% for 300+ assists). A single 0.40 floor lifts 75% of
assisted threes, so the floor is set by kind at the 5th percentile, which catches only the hardest
shots of each kind (XFG_FLOOR_PCTL in config.py).

Inputs: scripts/analysis/credit_curve_cache/xfg/ and the 2025-26 staging parquet. Analysis only.
"""
import os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
os.chdir(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
sys.stdout.reconfigure(encoding="utf-8")
import numpy as np, pandas as pd
from scripts.analysis import xfg_prior_test as X

shots, pas = X.load_cache("2025-26")
pct = X.pct_ast("2025-26")
pas_h = X.halves(pas)
t_half = X.by_half(pas_h, pct)
y1, y2 = X.season_totals("2025-26"), X.season_totals("2026-27")

d = shots["shot_distance"].fillna(0)
shots["kind"] = np.select([shots["three"].astype(bool), d < 3, d < 10, d < 16], ["three", "rim", "3-10", "10-16"], "16+ two")
desc = shots["descriptor"].fillna("").str.lower()
shots["drib"] = desc.apply(lambda s: any(w in s for w in X.DRIBBLE_WORDS))
base = shots[~shots["drib"]]                       # the shots the estimate uses
mean_k = base.groupby("kind").xfg.mean()
am = base[(base.made == 1) & base.assist_id.notna()]
print("kinds (no dribble word): league xFG mean / share of assisted makes under 0.40")
print(pd.DataFrame({"mean xFG": mean_k, "assisted makes": am.groupby("kind").size(),
                    "under 0.40": am.groupby("kind").xfg.apply(lambda x: (x < .4).mean())}).round(3).to_string())
for p in [1, 5, 10, 25]:
    print(f"  {p}th percentile of xFG by kind:", base.groupby("kind").xfg.quantile(p / 100).round(3).to_dict())

def makes(floor_by_kind, src_pas):
    a = shots[(shots.made == 1) & shots.assist_id.notna() & ~shots.drib].copy()
    a["PLAYER_ID"] = a["assist_id"].astype("int64")
    a = a.merge(src_pas[["PLAYER_ID", "game_date", "half"]], on=["PLAYER_ID", "game_date"], how="inner")
    a["v"] = np.where(a["three"], 3.0, 2.0)
    fl = a["kind"].map(floor_by_kind).fillna(0).to_numpy()
    q = np.maximum(a["xfg"].to_numpy(), fl)
    a["w"] = 1.0 / np.maximum(q, 0.01)
    return a.groupby(["PLAYER_ID", "half"]).agg(n_makes=("v", "size"), v=("v", "sum"), w=("w", "sum"))

stg = pd.read_parquet("assets/data/staging/2025-26__regular.parquet").dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
stg["PLAYER_ID"] = stg.PLAYER_ID.astype("int64"); stg = stg.set_index("PLAYER_ID")
PA, AST = stg["nba_pass__POTENTIAL_AST"], stg["nba_trad__AST"]

def count_check(mk):
    w = mk.xs(0, level="half")["w"]
    ids = w.index.intersection(PA.index[(AST >= 100)])
    e, r = w.loc[ids], PA.loc[ids]
    f = r.sum() / e.sum(); err = (e * f / r - 1).abs()
    big = AST.loc[ids] >= 300
    return err.median(), err.quantile(.9), err[big].median(), err[big].quantile(.9)

def run(label, fk):
    mk_h = makes(fk, pas_h)
    oe = X.odd_even(t_half, mk_h, 50)
    mk_f = makes(fk, pas.assign(half=0))
    yoy = X.year_over_year(y1, y2, mk_f.xs(0, level="half"), 50)
    c = count_check(mk_f)
    print(f"{label:44s} odd/even {min(oe['estimate'].values()):.4f} | yoy best {min(yoy['estimate'].values()):.4f} alone {yoy['alone']:.4f} | "
          f"count vs real PA: med {c[0]:.3f} p90 {c[1]:.3f} 300+ med {c[2]:.3f} p90 {c[3]:.3f}")

kinds = list(mean_k.index)
print(f"\n{'':44s} (lower is better everywhere)")
run("no floor", {})
for f in [0.2, 0.3, 0.4]:
    run(f"one floor {f:.2f} (today 0.40)", {k: f for k in kinds})
for p in [1, 5, 10, 25]:
    run(f"floor by kind = {p}th percentile of its xFG", base.groupby("kind").xfg.quantile(p / 100).to_dict())
for f in [0.4, 0.5, 0.6, 0.7, 0.8]:
    run(f"floor by kind = {f:.1f} x its average xFG", (mean_k * f).to_dict())
print("\nyoy n:", X.year_over_year(y1, y2, makes({}, pas.assign(half=0)).xs(0, level="half"), 50)["n"])

print("\nimpact on qualified players (600+ poss), padding 600 toward the estimate, change in rPC/75 vs today's 0.40 floor")
def prior_of(fk):
    mk = makes(fk, pas.assign(half=0)).xs(0, level="half")
    return X.estimate(mk, y1["plays"], y1["pts"], 50)
p_now = prior_of({k: 0.40 for k in kinds})
lg = y1.pts.sum() / y1.plays.sum()
q = y1[y1.poss >= 600]
# share of each passer's assisted makes that are threes
a3 = am.assign(PLAYER_ID=am.assist_id.astype("int64")).groupby("PLAYER_ID").three.mean()
for lab, fk in [("5th percentile by kind", base.groupby("kind").xfg.quantile(.05).to_dict()),
                ("10th percentile by kind", base.groupby("kind").xfg.quantile(.10).to_dict())]:
    p_new = prior_of(fk)
    pad = lambda p: (p.loc[q.index] * 600 + q.pts) / (q.plays + 600)
    d75 = (pad(p_new) - pad(p_now)) * q.plays / q.poss * 75
    out = pd.DataFrame({"Player": q.Player, "plays": q.plays, "threes share": a3.reindex(q.index), "d75": d75})
    print(f"\n{lab}: median |change| {d75.abs().median():.3f}, 90th pct {d75.abs().quantile(.9):.3f}, max {d75.abs().max():.3f}; "
          f"corr with three share {out[['threes share','d75']].corr().iloc[0,1]:.2f}")
    print(out.sort_values("d75").iloc[list(range(4)) + list(range(-4, 0))].round(3).to_string())
