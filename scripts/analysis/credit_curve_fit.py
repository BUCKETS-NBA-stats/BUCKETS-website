"""
scripts/analysis/credit_curve_fit.py

Step 5 of docs/2026-12-03_baseline_refinement_plan.md — fit the credit curve s(x)
for each of the seven play types, three ways, and triangulate:

  1. Covariance ratio     one average player share per play type (noise-free moments)
  2. Shrink + regress     per-player noise correction, then weighted NLS with s(x) inside
  3. Simulation matching  generative model simulated on the real pairs; match the
                          average and spread of period-2 excess by period-1 bins

Data: scripts/analysis/credit_curve_data.py (run it first to build the cache).
Output: docs/credit_curve_results.md, figures in scripts/analysis/credit_curve_figures/

Analysis only. Does NOT modify the pipeline.
"""

import os
import sys
from datetime import datetime, timezone

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

import scripts.analysis.credit_curve_data as cd

KEYS = cd.KEYS
LABEL = cd.LABELS
NOISE_MIN_POSS = 200
RNG_SEED = 20261203
PHI_BASE = 2.0
W_MIN = 0.25  # smallest steepness scale: keeps s(x) a smooth curve, never a step
PHI_SENS = (1.0, 3.0)
AGE0 = 27.0
GRID = np.linspace(-4.0, 12.0, 1601)  # x grid for numerical integrals


# ── Noise model ───────────────────────────────────────────────────────────────

def noise_model(S: pd.DataFrame, k: str) -> dict:
    """(y − e)² = α·e² + φ·100e/(L·P), no intercept, player-seasons with play-type data."""
    d = S[(S["poss"] >= NOISE_MIN_POSS) & S["has_pt"] & S["position_index"].notna()]
    e, y, L, P = d[f"e_{k}"], d[f"y_{k}"], d[f"L_{k}"], d["poss"]
    A = np.column_stack([e ** 2, 100 * e / (L * P)])
    coef, *_ = np.linalg.lstsq(A, (y - e) ** 2, rcond=None)
    return {"alpha": float(coef[0]), "phi": float(coef[1]), "n": len(d)}


def sig2(e, L, P, phi):
    """Sampling variance of observed y."""
    return phi * e * 100 / (L * np.maximum(P, 1e-9))


def prior_spread(S: pd.DataFrame, k: str, phi: float) -> tuple[float, float]:
    """True spread around expected given φ: (y − e)² − σ² = a·e² + b, qualified player-seasons."""
    d = S[(S["poss"] >= cd.POSS_MIN) & S["has_pt"] & S["position_index"].notna()]
    e, y = d[f"e_{k}"], d[f"y_{k}"]
    r = (y - e) ** 2 - sig2(e, d[f"L_{k}"], d["poss"], phi)
    coef, *_ = np.linalg.lstsq(np.column_stack([e ** 2, np.ones(len(e))]), r, rcond=None)
    return max(float(coef[0]), 1e-6), max(float(coef[1]), 0.0)


def tau2(e, a, b):
    return a * e ** 2 + b


# ── Credit curve s(x) ─────────────────────────────────────────────────────────

def sigmoid(z):
    return 1.0 / (1.0 + np.exp(-z))


def softplus(z):
    return np.logaddexp(0.0, z)


def s_curve(x, lo, hi, m, w):
    return lo + (hi - lo) * sigmoid((x - m) / w)


def S_int(x, lo, hi, m, w):
    """∫₀ˣ s(u) du (closed form)."""
    return lo * x + (hi - lo) * w * (softplus((x - m) / w) - softplus(-m / w))


def unpack_s(q):
    """Unconstrained (q0..q3) -> lo, hi, m, w with 0 ≤ lo ≤ hi ≤ 1, w > 0."""
    lo = sigmoid(q[0])
    hi = lo + (1 - lo) * sigmoid(q[1])
    return lo, hi, q[2], np.exp(q[3])


def avg_share(y, e, sp):
    """Play-weighted average credit share for a player at volume y with expected e:
    (1/y) ∫_{−e}^{y−e} s(x) dx."""
    lo, hi, m, w = sp
    y = np.asarray(y, float)
    num = S_int(y - e, lo, hi, m, w) - S_int(-np.asarray(e, float), lo, hi, m, w)
    return np.where(y > 1e-9, num / np.maximum(y, 1e-9), s_curve(-np.asarray(e, float), lo, hi, m, w))


# ── Method 1: covariance ratio ────────────────────────────────────────────────

def cov_moments(g: pd.DataFrame, nm: dict) -> dict:
    x1, x2 = g["x1"].to_numpy(), g["x2"].to_numpy()
    s1 = sig2(g["e1"], g["L1"], g["P1"], nm["phi"]).to_numpy()
    s2 = sig2(g["e2"], g["L2"], g["P2"], nm["phi"]).to_numpy()
    cov = float(np.cov(x1, x2)[0, 1])
    v1_true = float(np.var(x1, ddof=1) - s1.mean())
    dchg = float(np.var(x2 - x1, ddof=1) - (s1.mean() + s2.mean()))  # real change variance
    return {"n": len(g), "cov": cov, "v1_true": v1_true, "v1_obs": float(np.var(x1, ddof=1)),
            "noise_share": float(s1.mean() / np.var(x1, ddof=1)), "real_change_var": dchg,
            "mean_x1": float(x1.mean()), "mean_x2": float(x2.mean())}


def cov_ratio(pk: pd.DataFrame, nm: dict) -> dict:
    m = {g: cov_moments(pk[pk["group"] == g], nm) for g in ("stay", "move", "insea")}
    st, mv, ins = m["stay"], m["move"], m["insea"]
    out = {
        # same-distribution assumption: Cov_move / Cov_stay
        "share_between": mv["cov"] / st["cov"],
        # relaxed: each group's slope on its own true variance, then ratio
        "share_between_adj": (mv["cov"] / mv["v1_true"]) / (st["cov"] / st["v1_true"]),
        # in-season: no drift, so slope on true variance = share
        "share_insea": ins["cov"] / ins["v1_true"],
        "stay_persist": st["cov"] / st["v1_true"],
        # dispersion view: extra real change for movers ≈ team part lost + gained (≈ 2·Var(team))
        "share_dispersion": 1 - 0.5 * (mv["real_change_var"] - st["real_change_var"]) / st["v1_true"],
    }
    out["moments"] = m
    return out


def cluster_boot(pk: pd.DataFrame, fn, n: int, rng) -> np.ndarray:
    ids = pk["PLAYER_ID"].unique()
    groups = {pid: idx for pid, idx in pk.groupby("PLAYER_ID").indices.items()}
    res = []
    for _ in range(n):
        draw = rng.choice(ids, size=len(ids), replace=True)
        idx = np.concatenate([groups[p] for p in draw])
        res.append(fn(pk.iloc[idx]))
    return np.array(res)


# ── Method 2: shrink + weighted nonlinear least squares ──────────────────────

from scipy.optimize import least_squares


def shrink(pk: pd.DataFrame, a: float, b: float, phi: float) -> np.ndarray:
    t2 = tau2(pk["e1"].to_numpy(), a, b)
    s1 = sig2(pk["e1"], pk["L1"], pk["P1"], phi).to_numpy()
    return (t2 / (t2 + s1)) * pk["x1"].to_numpy()


def m2_predict(th, xh, grp, age, dt):
    cs, cm, ci, b1, b2, b3, q0, q1, q2, q3, a1, a2 = th
    sp = unpack_s([q0, q1, q2, q3])
    Gp = b1 + 2 * b2 * GRID + 3 * b3 * GRID ** 2
    integrand = s_curve(GRID, *sp) * Gp
    cum = np.concatenate([[0.0], np.cumsum(0.5 * (integrand[1:] + integrand[:-1]) * np.diff(GRID))])
    cum -= np.interp(0.0, GRID, cum)
    F_move = np.interp(xh, GRID, cum)
    G = b1 * xh + b2 * xh ** 2 + b3 * xh ** 3
    F_in = S_int(xh, *sp)
    agec = dt * (a1 * (age - AGE0) + a2 * (age - AGE0) ** 2)
    return np.select([grp == "stay", grp == "move"], [cs + G, cm + F_move], ci + F_in) + agec


def fit_m2(pk: pd.DataFrame, S: pd.DataFrame, k: str, phi: float, th0=None, a_b=None) -> dict:
    a, b = a_b if a_b is not None else prior_spread(S, k, phi)
    xh = shrink(pk, a, b, phi)
    grp = pk["group"].to_numpy(); age = pk["age"].fillna(AGE0).to_numpy(); dt = pk["dt"].to_numpy()
    x2 = pk["x2"].to_numpy()
    s2 = sig2(pk["e2"], pk["L2"], pk["P2"], phi).to_numpy()
    th = np.array(th0 if th0 is not None else [0, 0, 0, 0.8, 0, 0, -1.0, 0.5, 0.5, np.log(0.5), 0, 0], float)
    lb = [-5, -5, -5, -2, -2, -2, -8, -8, -4, np.log(W_MIN), -1, -1]
    ub = [5, 5, 5, 3, 2, 2, 8, 8, 8, np.log(5.0), 1, 1]
    om2 = np.var(x2) * 0.3
    for _ in range(4):
        wt = 1 / np.sqrt(s2 + om2)
        r = least_squares(lambda t: (x2 - m2_predict(t, xh, grp, age, dt)) * wt, th, bounds=(lb, ub))
        th = r.x
        res = x2 - m2_predict(th, xh, grp, age, dt)
        om2 = max(float(np.mean(res ** 2 - s2)), 1e-4)
    out = {"theta": th, "s": unpack_s(th[6:10]), "omega2": om2, "a": a, "b": b, "cost": r.cost, "n": len(x2)}
    # Flat-share comparison (lo = hi): same model with the curve replaced by one constant
    wt = 1 / np.sqrt(s2 + om2)

    def flat_res(t):
        full = np.r_[t[:6], t[6], -30.0, 0.0, 0.0, t[7:9]]
        return (x2 - m2_predict(full, xh, grp, age, dt)) * wt
    rf = least_squares(flat_res, np.r_[th[:6], 0.5, th[10:12]])
    rc_cost = float(np.sum(((x2 - m2_predict(th, xh, grp, age, dt)) * wt) ** 2) / 2)
    out["flat_s"] = float(sigmoid(rf.x[6]))
    out["aic_gain_curve"] = float(len(x2) * np.log(rf.cost / rc_cost) - 2 * 3)
    return out


# ── Method 3: simulation matching ────────────────────────────────────────────

M3_R = 30
BIN_Q = [0.10, 0.25, 0.50, 0.75, 0.90, 0.97]
GROUPS = ("stay", "move", "insea")


class M3Data:
    """Fixed covariates, fixed random draws (common random numbers) and real moments."""

    def __init__(self, pk: pd.DataFrame, phi: float, age_coef=(0.0, 0.0), seed: int = RNG_SEED, x2_override=None,
                 x1_override=None, dist: str = "lognormal"):
        self.phi = phi
        self.dist = dist
        self.grp = pk["group"].to_numpy()
        self.e1 = pk["e1"].to_numpy(); self.e2 = pk["e2"].to_numpy()
        self.L1 = pk["L1"].to_numpy(); self.L2 = pk["L2"].to_numpy()
        self.P1 = pk["P1"].to_numpy(); self.P2 = pk["P2"].to_numpy()
        age = pk["age"].fillna(AGE0).to_numpy(); dt = pk["dt"].to_numpy()
        x1 = pk["x1"].to_numpy() if x1_override is None else x1_override
        x2 = pk["x2"].to_numpy() if x2_override is None else x2_override
        self.age_adj = dt * (age_coef[0] * (age - AGE0) + age_coef[1] * (age - AGE0) ** 2)
        x2 = x2 - self.age_adj
        self.edges = np.r_[-np.inf, np.quantile(x1, BIN_Q), np.inf]
        r = np.random.default_rng(seed)
        n = len(x1)
        self.z = {nm: r.standard_normal((n, M3_R)) for nm in ("true", "n1", "n2", "eta", "team")}
        if dist == "gamma":
            from scipy.stats import norm
            self.u_true = norm.cdf(self.z["true"])
        self.real = self.moments(x1, x2, self.grp)

    def moments(self, x1, x2, grp):
        """Per group and x1 bin: share of the group in the bin, mean x2, SD x2 (flattened over draws)."""
        out = {}
        for g in GROUPS:
            m = grp == g
            a1, a2 = x1[m].ravel(), x2[m].ravel()
            b = np.digitize(a1, self.edges[1:-1])
            for j in range(len(self.edges) - 1):
                sel = b == j
                nj = int(sel.sum())
                out[(g, j)] = (nj / max(len(a1), 1),
                               float(a2[sel].mean()) if nj else np.nan,
                               float(a2[sel].std()) if nj > 1 else np.nan, nj, len(a1))
        return out


def m3_unpack(t):
    lo, hi, m, w = unpack_s(t[0:4])
    w = max(w, W_MIN)
    kappa, rho, cs, cm, ci = np.exp(t[4]), t[5], t[6], t[7], t[8]
    om, psi, omi = np.exp(t[9]), np.exp(t[10]), np.exp(t[11])
    return (lo, hi, m, w), kappa, rho, cs, cm, ci, om, psi, omi


def m3_simulate(t, D: M3Data):
    sp, kappa, rho, cs, cm, ci, om, psi, omi = m3_unpack(t)
    e1 = D.e1[:, None]; e2 = D.e2[:, None]
    if D.dist == "gamma":
        from scipy.stats import gamma
        y1 = e1 * gamma.ppf(D.u_true, a=1 / kappa ** 2, scale=kappa ** 2)   # gamma, mean e, CV κ
    else:
        sl2 = np.log1p(kappa ** 2)
        y1 = e1 * np.exp(np.sqrt(sl2) * D.z["true"] - sl2 / 2)          # lognormal, mean e, CV κ
    X1 = y1 - e1
    Sp = S_int(X1, *sp)                                               # player part
    g = D.grp[:, None]
    X2 = np.where(g == "stay", rho * X1 + cs + om * D.z["eta"],
         np.where(g == "move", rho * Sp + cm + psi * D.z["team"] + om * D.z["eta"],
                  Sp + ci + psi * D.z["team"] + omi * D.z["eta"]))
    y2 = np.maximum(e2 + X2, 0.0)

    def observe(y, L, P, z):
        mu = y * L[:, None] * P[:, None] / 100
        n = np.maximum(mu + np.sqrt(D.phi * mu) * z, 0.0)
        n = np.where(n < 10, 0.0, n)                                  # NBA.com omits rows under 10
        return 100 * n / (L[:, None] * P[:, None])

    x1o = observe(y1, D.L1, D.P1, D.z["n1"]) - e1
    x2o = observe(y2, D.L2, D.P2, D.z["n2"]) - e2
    return x1o, x2o


def m3_loss(t, D: M3Data, which=("frac", "mean", "sd"), groups=GROUPS):
    x1o, x2o = m3_simulate(t, D)
    sim = D.moments(x1o, x2o, np.repeat(D.grp[:, None], M3_R, axis=1))
    tot = 0.0
    for (g, j), (fr, mu, sd, nj, ng) in D.real.items():
        if g not in groups:
            continue
        sfr, smu, ssd, snj, _ = sim[(g, j)]
        if "frac" in which:
            tot += ((sfr - fr) / np.sqrt(max(fr * (1 - fr), 0.01) / ng)) ** 2
        if nj >= 8 and snj >= 8:
            if "mean" in which:
                tot += ((smu - mu) / (sd / np.sqrt(nj))) ** 2
            if "sd" in which:
                tot += ((ssd - sd) / (sd / np.sqrt(2 * nj))) ** 2
        elif nj >= 8:
            tot += 50.0  # simulated bin empty where real data has players
    return float(tot)


def fit_m3(D: M3Data, t0=None, maxiter=4000) -> dict:
    from scipy.optimize import minimize
    t = np.array(t0 if t0 is not None else
                 [0.0, 0.0, 0.5, np.log(0.5), np.log(0.5), 0.85, 0.0, 0.0, 0.0, np.log(0.2), np.log(0.2), np.log(0.1)],
                 float)
    # Stage A: true-spread and stayer parameters (κ, ρ, c_s, ω), matched on stayers + x1 distribution of all groups
    ia = [4, 5, 6, 9]

    def la(u):
        tt = t.copy(); tt[ia] = u
        return m3_loss(tt, D, which=("frac", "mean", "sd"), groups=("stay",)) + \
            m3_loss(tt, D, which=("frac",), groups=("move", "insea"))
    ra = minimize(la, t[ia], method="Nelder-Mead", options={"maxiter": maxiter // 2, "xatol": 1e-3, "fatol": 1e-3})
    t[ia] = ra.x
    # Stage B: curve and mover parameters, matched on movers' and in-season movers' mean and SD
    ib = [0, 1, 2, 3, 7, 8, 10, 11]

    def lb(u):
        tt = t.copy(); tt[ib] = u
        return m3_loss(tt, D, which=("mean", "sd"), groups=("move", "insea"))
    best = None
    for start in ([t[0], t[1], t[2], t[3]], [-2.0, 2.0, 0.0, np.log(0.5)], [1.0, -1.0, 1.0, np.log(1.0)]):
        u0 = np.r_[start, t[[7, 8, 10, 11]]]
        rb = minimize(lb, u0, method="Nelder-Mead", options={"maxiter": maxiter, "xatol": 1e-3, "fatol": 1e-3})
        if best is None or rb.fun < best.fun:
            best = rb
    t[ib] = best.x
    sp, kappa, rho, cs, cm, ci, om, psi, omi = m3_unpack(t)
    return {"theta": t, "s": sp, "kappa": kappa, "rho": rho, "cs": cs, "cm": cm, "ci": ci,
            "omega": om, "psi": psi, "omega_in": omi, "lossA": float(ra.fun), "lossB": float(best.fun)}


# ── Pricing a curve (step-4 machinery) ───────────────────────────────────────

def credit_share(y, e, sp, pricing: str = "from_expected"):
    """Play-weighted share of a player's plays credited at half-court PPP.
    from_expected: created plays = ∫₀ˣ s for x = y − e > 0 (volume up to expected is the role's); 0 below.
    from_zero:     every play from zero volume earns its marginal share, (1/y)∫_{−e}^{y−e} s."""
    y = np.asarray(y, float); e = np.asarray(e, float)
    if pricing == "from_zero":
        return np.clip(avg_share(y, e, sp), 0, 1)
    x = y - e
    created = np.where(x > 0, S_int(np.maximum(x, 0), *sp), 0.0)
    return np.where(y > 1e-9, np.clip(created / np.maximum(y, 1e-9), 0, 1), 0.0)


def price(long: pd.DataFrame, sp_by_key: dict, pricing: str = "from_expected") -> pd.Series:
    """Baseline per (player-season, play type) under the given curves."""
    y = long["plays"] / (long["rate"] * long["poss"].fillna(0) / 100).clip(lower=1e-9)
    out = pd.Series(np.nan, index=long.index)
    for k, sp in sp_by_key.items():
        m = long["key"] == k
        A = credit_share(y[m].to_numpy(), long.loc[m, "exp_ratio"].to_numpy(), sp, pricing)
        out[m] = (1 - A) * long.loc[m, "own_avg"].to_numpy() + A * long.loc[m, "HC"].to_numpy()
    return out


FLAT = lambda c: (float(c), float(c) + 1e-9, 0.0, 1.0)


# ── Stage 1: fit everything (slow parts cached) ───────────────────────────────

RESULTS_PKL = os.path.join(cd.CACHE_DIR, "fit_results.pkl")
FIG_DIR = os.path.join(os.path.dirname(__file__), "credit_curve_figures")
RESULTS_DOC = os.path.join(REPO_ROOT, "docs", "credit_curve_results.md")


def boot_ids(pk: pd.DataFrame, rng):
    ids = pk["PLAYER_ID"].unique()
    groups = pk.groupby("PLAYER_ID").indices
    draw = rng.choice(ids, size=len(ids), replace=True)
    return np.concatenate([groups[p] for p in draw])


def fit_all(n_boot_m2: int, n_boot_m3: int, keys=KEYS) -> dict:
    import pickle
    d = cd.load()
    S, pairs = d["seasons"], d["pairs"]
    rng = np.random.default_rng(RNG_SEED)
    res = {}
    for k in keys:
        t0 = datetime.now()
        pk = pairs[pairs["key"] == k].reset_index(drop=True)
        r = {"n": pk["group"].value_counts().to_dict()}
        # Noise diagnostics + covariance ratio (φ base and sensitivity)
        r["noise_xs"] = noise_model(S, k)
        r["cov"] = {phi: {c: v for c, v in cov_ratio(pk, {"phi": phi}).items()} for phi in (PHI_BASE,) + PHI_SENS}
        keys_c = ("share_between", "share_between_adj", "share_insea", "share_dispersion")
        r["cov_boot"] = cluster_boot(pk, lambda g: [cov_ratio(g, {"phi": PHI_BASE})[c] for c in keys_c], 300, rng)
        # Method 2 + sensitivity + robustness
        f2 = fit_m2(pk, S, k, PHI_BASE)
        r["m2"] = f2
        r["m2_phi"] = {phi: fit_m2(pk, S, k, phi, th0=f2["theta"]) for phi in PHI_SENS}
        stable = pk[~((pk["group"] != "stay") & ((pk["pos2"] - pk["pos1"]).abs() > 0.5))]
        r["m2_rob"] = {
            "no_role_change": fit_m2(stable, S, k, PHI_BASE, th0=f2["theta"]),
            "between_only": fit_m2(pk[pk["group"] != "insea"], S, k, PHI_BASE, th0=f2["theta"]),
            "insea_only": fit_m2(pk[pk["group"] != "move"], S, k, PHI_BASE, th0=f2["theta"]),
        }
        bs = []
        for _ in range(n_boot_m2):
            idx = boot_ids(pk, rng)
            try:
                fb = fit_m2(pk.iloc[idx], S, k, PHI_BASE, th0=f2["theta"], a_b=(f2["a"], f2["b"]))
                bs.append((fb["s"], fb["flat_s"]))
            except Exception:
                pass
        r["m2_boot"] = bs
        # Method 3 (lognormal base, gamma robustness), age adjusted with method-2 age terms
        D = M3Data(pk, PHI_BASE, age_coef=f2["theta"][10:12])
        f3 = fit_m3(D)
        r["m3"] = f3
        r["m3_gamma"] = fit_m3(M3Data(pk, PHI_BASE, age_coef=f2["theta"][10:12], dist="gamma"), t0=f3["theta"])
        b3 = []
        for i in range(n_boot_m3):
            idx = boot_ids(pk, rng)
            Db = M3Data(pk.iloc[idx], PHI_BASE, age_coef=f2["theta"][10:12], seed=RNG_SEED + i + 1)
            b3.append(fit_m3(Db, t0=f3["theta"], maxiter=1500)["s"])
        r["m3_boot"] = b3
        # Same-population check: noise-adjusted mean and SD of period-1 excess by group
        r["popcheck"] = {g: (m["mean_x1"], np.sqrt(max(m["v1_true"], 0)), m["n"])
                         for g, m in r["cov"][PHI_BASE]["moments"].items()}
        res[k] = r
        path = RESULTS_PKL.replace(".pkl", f"_{k}.pkl")   # one file per play type, so play types can run in parallel
        with open(path + ".tmp", "wb") as f:
            pickle.dump(r, f)
        os.replace(path + ".tmp", path)
        print(f"[OK]   {LABEL[k]}: fitted in {(datetime.now() - t0).seconds}s "
              f"(M2 boot {len(bs)}, M3 boot {len(b3)})", flush=True)
    return res


def recovery_test(keys=("offrebound", "offscreen", "transition")) -> None:
    """Simulated league with a known curve and the real pairs' possessions; can methods 2 and 3 recover it?"""
    d = cd.load()
    S, pairs = d["seasons"], d["pairs"]
    xs = np.array([-0.5, 0.0, 0.5, 1.0, 2.0])

    def q_of(lo, hi, m, w):
        r = min((hi - lo) / (1 - lo), 1 - 1e-9)
        return [np.log(lo / (1 - lo)), np.log(max(r, 1e-9) / (1 - max(r, 1e-9))), m, np.log(w)]
    truths = [("rising 0.2 → 0.9", (0.2, 0.9, 0.5, 0.5), 2), ("constant 0.7", (0.7, 0.7, 0.5, 0.5), 1)]
    L = ["Simulated pairs use each real pair's possessions, expected volume and group, with method 3's fitted "
         "spread and stayer parameters and a new-team part of SD 0.2 for movers. Values are s(x) at "
         f"x = {', '.join(f'{x:+.1f}' for x in xs)}.", "",
         "| Play type | Truth | Rep | True s | Method 2 curve | Method 2 single share | Method 2 AIC gain | Method 3 curve |",
         "|---|---|---|---|---|---|---|---|"]
    for k in keys:
        pk = pairs[pairs["key"] == k].reset_index(drop=True)
        f2 = fit_m2(pk, S, k, PHI_BASE)
        f3 = fit_m3(M3Data(pk, PHI_BASE, age_coef=f2["theta"][10:12]))
        for tn, tv, reps in truths:
            for rep in range(reps):
                th = f3["theta"].copy(); th[0:4] = q_of(*tv); th[10] = np.log(0.2)
                x1o, x2o = m3_simulate(th, M3Data(pk, PHI_BASE, seed=1000 + rep))
                syn = pk.copy(); syn["x1"] = x1o[:, 0]; syn["x2"] = x2o[:, 0]; syn["age"] = AGE0
                g2 = fit_m2(syn, S, k, PHI_BASE)
                g3 = fit_m3(M3Data(syn, PHI_BASE, seed=7))
                fmt = lambda sp: " / ".join(f"{v:.2f}" for v in s_curve(xs, *sp))
                L.append(f"| {LABEL[k]} | {tn} | {rep + 1} | {fmt(tv)} | {fmt(g2['s'])} | {g2['flat_s']:.2f} | "
                         f"{g2['aic_gain_curve']:+.1f} | {fmt(g3['s'])} |")
                print(L[-1], flush=True)
    os.makedirs(cd.CACHE_DIR, exist_ok=True)
    with open(os.path.join(cd.CACHE_DIR, "recovery.txt"), "w", encoding="utf-8") as f:
        f.write(chr(10).join(L))


if __name__ == "__main__":
    import argparse
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    import warnings
    warnings.filterwarnings("ignore", category=RuntimeWarning)
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["fit", "recovery", "report", "all"], default="all")
    ap.add_argument("--boot-m2", type=int, default=300)
    ap.add_argument("--boot-m3", type=int, default=20)
    ap.add_argument("--keys", nargs="*", default=KEYS)
    args = ap.parse_args()
    if args.stage in ("fit", "all"):
        fit_all(args.boot_m2, args.boot_m3, args.keys)
    if args.stage in ("recovery", "all"):
        recovery_test()
    if args.stage in ("report", "all"):
        from scripts.analysis.credit_curve_report import report
        report()
